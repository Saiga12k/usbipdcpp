#include <algorithm>
#include <memory>

namespace {
bool is_uvc_video_streaming(const UsbInterface& interface) {
    constexpr int video_streaming_subclass = 0x02;
    return interface.interface_class == LIBUSB_CLASS_VIDEO &&
           interface.interface_subclass == video_streaming_subclass;
}
}

void LibusbDeviceHandler::start_video_queue() {
    video_ = {};
    if (!device_handler_config.enable_km6_c920_video_queue || wrapped_fd_ < 0) return;

    // Reserve slots according to the audited backend's splitting rule.
    const auto* version = libusb_get_version();
    if (version->major != 1 || version->minor != 0 || version->micro != 30) {
        SPDLOG_WARN("KM6 C920 queue unavailable with libusb {}.{}.{}",
                    version->major, version->minor, version->micro);
        return;
    }
    libusb_device_descriptor descriptor{};
    if (libusb_get_device_descriptor(libusb_get_device(native_handle), &descriptor) != 0 ||
        descriptor.idVendor != 0x046d || descriptor.idProduct != 0x08e5)
        return;

    try {
        video_.waiting.reserve(video_request_budget);
        video_worker_ = std::thread(&LibusbDeviceHandler::run_video_queue, this);
        video_.target = true;
    } catch (const std::exception& error) {
        SPDLOG_WARN("KM6 C920 queue unavailable: {}", error.what());
    }
}

void LibusbDeviceHandler::stop_video_queue() {
    if (!video_.target) return;
    {
        std::lock_guard lock(transfers_mutex_);
        while (!video_.waiting.empty())
            discard_video_locked(video_.waiting.front(), -ECONNRESET);
        video_wake_.notify_one();
    }
    video_worker_.join();
}

void LibusbDeviceHandler::discard_video_locked(libusb_callback_args* cb, int error,
                                               std::optional<std::uint32_t> unlink) {
    if (cb->video_queued) std::erase(video_.waiting, cb);
    transfers_.erase(cb->seqnum);
    // Response construction or enqueue can throw. Reclaim the removed request
    // on either path, even if its transfer has already moved into a response.
    const auto reclaim = [this](libusb_callback_args* args) {
        args->transfer.reset();
        if (!callback_args_pool_.free(args)) delete args;
        decrement_pending_and_notify();
    };
    const std::unique_ptr<libusb_callback_args, decltype(reclaim)> pending(cb, reclaim);
    if (!client_disconnection) {
        if (unlink) {
            responder->submit_ret_unlink(UsbIpResponse::UsbIpRetUnlink::create_ret_unlink(*unlink, error));
        } else {
            auto* transfer = static_cast<libusb_transfer*>(cb->transfer.get());
            for (int i = 0; i < transfer->num_iso_packets; ++i) {
                auto& packet = transfer->iso_packet_desc[i];
                packet.actual_length = 0;
                packet.status = error2trxstat(error);
            }
            auto response = UsbIpResponse::UsbIpRetSubmit::create_ret_submit(
                cb->seqnum, error, 0, 0, transfer->num_iso_packets, std::move(cb->transfer));
            response.error_count = response.number_of_packets;
            responder->submit_ret_submit(std::move(response));
        }
    }
}

void LibusbDeviceHandler::run_video_queue() {
    try {
        using Clock = std::chrono::steady_clock;
        std::unique_lock lock(transfers_mutex_);
        while (!client_disconnection && !device_removed) {
            if (video_.waiting.empty()) {
                video_wake_.wait(lock);
                continue;
            }
            auto* cb = video_.waiting.front();
            const auto deadline = cb->video_deadline;
            const auto now = Clock::now();
            if (now >= deadline) {
                ++video_.expired;
                report_video_queue(false);
                discard_video_locked(cb, -ETIMEDOUT);
            } else if (!video_.changing_alt && !video_.draining_old_alt &&
                       video_.reserved_urbs + cb->video_urb_slots <= video_in_flight_limit) {
                video_.waiting.erase(video_.waiting.begin());
                cb->video_queued = false;
                const auto waited = now - (deadline - video_wait_limit);
                video_.max_wait = std::max(video_.max_wait,
                                           std::chrono::duration_cast<std::chrono::microseconds>(waited));
                submit_video_locked(cb);
            } else {
                video_wake_.wait_until(lock, deadline);
            }
        }
    } catch (...) {
        // A failed response enqueue cannot be recovered within this session.
        // discard_video_locked has already reclaimed any removed request.
    }

    // Shutdown wakes the receiver, which joins this worker and drains libusb.
    // Both the transfer lock and the failing request must be gone first.
    if (client_disconnection) return;
    try {
        trigger_session_stop();
    } catch (...) {
        // The existing stop path may throw from logging after socket shutdown.
        // Do not let it escape the thread entry point.
    }
}

void LibusbDeviceHandler::accept_video(libusb_callback_args* cb, int packets) {
    std::lock_guard lock(transfers_mutex_);
    if (packets <= 0) {
        discard_video_locked(cb, -EINVAL);
        return;
    }
    video_.max_packets = std::max(video_.max_packets, packets);
    cb->video_urb_slots = 1 + (packets - 1) / usbfs_iso_packets_per_urb;
    if (cb->video_urb_slots > video_in_flight_limit) {
        ++video_.oversized;
        report_video_queue(false);
        discard_video_locked(cb, -EMSGSIZE);
        return;
    }
    unsigned int requested_urbs = video_.reserved_urbs + cb->video_urb_slots;
    for (const auto* waiting : video_.waiting)
        requested_urbs += waiting->video_urb_slots;
    if (requested_urbs > video_request_budget) {
        ++video_.full;
        report_video_queue(false);
        discard_video_locked(cb, -EAGAIN);
        return;
    }
    cb->video_deadline = std::chrono::steady_clock::now() + video_wait_limit;
    cb->video_queued = true;
    video_.waiting.push_back(cb);
    video_wake_.notify_one();
}

void LibusbDeviceHandler::submit_video_locked(libusb_callback_args* cb) {
    auto* transfer = static_cast<libusb_transfer*>(cb->transfer.get());
    // Unsubmitted packets can survive a partial submit failure without libusb
    // updating their descriptors. Start with no captured bytes for every packet.
    for (int i = 0; i < transfer->num_iso_packets; ++i) {
        transfer->iso_packet_desc[i].actual_length = 0;
        transfer->iso_packet_desc[i].status = LIBUSB_TRANSFER_ERROR;
    }
    if (cb->video_urb_slots > 1)
        std::fill_n(transfer->buffer, transfer->length, 0);
    const auto take_errno = device_handler_config.take_iso_submit_errno;
    if (take_errno) take_errno();
    cb->video_submitted = true;
    const int result = libusb_submit_transfer(transfer);
    const int submit_errno = take_errno ? take_errno() : 0;
    if (submit_errno == ENOMEM) {
        if (++video_.enomem == 1) video_.next_report = {};
        report_video_queue(false);
    }
    if (result == 0) {
        // A partial submit failure is also reported asynchronously: retain all
        // reserved slots until libusb has retired every URB in the transfer.
        video_.reserved_urbs += cb->video_urb_slots;
        ++iso_diagnostics.submitted;
        return;
    }

    ++iso_diagnostics.failed;
    if (result == LIBUSB_ERROR_NO_DEVICE) device_removed = true;
    discard_video_locked(cb, result == LIBUSB_ERROR_NO_DEVICE ? -ESHUTDOWN : -EPIPE);
}

void LibusbDeviceHandler::video_reaped(unsigned int urb_slots) {
    std::lock_guard lock(transfers_mutex_);
    video_.reserved_urbs -= urb_slots;
    if (video_.reserved_urbs == 0) video_.draining_old_alt = false;
    video_wake_.notify_one();
}

void LibusbDeviceHandler::drain_old_video_locked() {
    while (!video_.waiting.empty())
        discard_video_locked(video_.waiting.front(), -ECONNRESET);
    video_.draining_old_alt = video_.reserved_urbs != 0;
    for (const auto& [sequence, cb] : transfers_) {
        if (cb->video_submitted) {
            cb->video_stale = true;
            cancel_tracked_transfer(static_cast<libusb_transfer*>(cb->transfer.get()));
        }
    }
    video_wake_.notify_one();
}

void LibusbDeviceHandler::reset_video_interface(bool changing) {
    std::lock_guard lock(transfers_mutex_);
    video_.changing_alt = changing;
    if (changing) drain_old_video_locked();
    video_wake_.notify_one();
}

void LibusbDeviceHandler::report_video_queue(bool closing) noexcept {
    if (!video_.target) return;
    const auto now = std::chrono::steady_clock::now();
    if (!closing && now < video_.next_report) return;
    video_.next_report = now + std::chrono::minutes(10);
    try {
        SPDLOG_INFO("KM6 C920 queue {} bus={} enomem={} full={} expired={} oversized={} reserved_urbs={} waiting={} "
                    "max_packets={} max_wait_us={}",
                    closing ? "closed" : "pressure", handle_device.busid, video_.enomem,
                    video_.full, video_.expired, video_.oversized, video_.reserved_urbs, video_.waiting.size(),
                    video_.max_packets, video_.max_wait.count());
    } catch (...) {
        // Logging must not interrupt transfer recovery.
    }
}
