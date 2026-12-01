#include <algorithm>

namespace {
std::atomic<int> requested_video_cap{0};
std::mutex calibration_lock;
unsigned int calibrated_depth = 0;
unsigned int calibrated_completion_ms = 0;
using VideoClock = std::chrono::steady_clock;
}

extern "C" int km6_video_queue_mode(int requested) {
    if (requested == 0 || requested == 1 || requested == 2 || requested == 4)
        requested_video_cap.store(requested);
    return requested_video_cap.load();
}

void LibusbDeviceHandler::QueueTiming::note(VideoClock::duration elapsed) {
    const auto ms = std::chrono::ceil<std::chrono::milliseconds>(elapsed).count();
    ++milliseconds[static_cast<std::size_t>(std::clamp<long long>(ms, 0, milliseconds.size() - 1))];
    ++count;
}

unsigned int LibusbDeviceHandler::QueueTiming::percentile(unsigned int percent) const {
    if (!count) return 0;
    const auto goal = (static_cast<std::uint64_t>(count) * percent + 99) / 100;
    std::uint64_t cumulative = 0;
    for (unsigned int i = 0; i < milliseconds.size(); ++i) {
        cumulative += milliseconds[i];
        if (cumulative >= goal) return i;
    }
    return milliseconds.size() - 1;
}

void LibusbDeviceHandler::start_video_queue() {
    libusb_device_descriptor descriptor{};
    const bool camera = wrapped_fd_ >= 0 && native_handle &&
        libusb_get_device_descriptor(libusb_get_device(native_handle), &descriptor) == 0 &&
        descriptor.idVendor == 0x046d && descriptor.idProduct == 0x08e5;
    video_ = {};
    if (!camera) return;
    video_.target = true;
    const auto selected = static_cast<unsigned int>(requested_video_cap.load());
    {
        std::lock_guard lock(calibration_lock);
        if (selected && calibrated_depth > selected && calibrated_completion_ms) {
            video_.cap = selected;
            video_.budget = calibrated_depth;
            video_.waiting_us = 1000 * calibrated_completion_ms *
                                ((calibrated_depth + selected - 1) / selected);
        }
    }
    if (video_.cap) {
        try {
            video_.waiting.reserve(video_.budget);
            video_worker_ = std::thread(&LibusbDeviceHandler::run_video_queue, this);
        } catch (...) {
            video_.cap = 0;
        }
    }
    std::lock_guard lock(transfers_mutex_);
    if (selected && !video_.cap) SPDLOG_WARN("KM6Q requested={} queue unavailable", selected);
    log_video_locked("open");
}

void LibusbDeviceHandler::stop_video_queue() {
    if (!video_.target) return;
    {
        std::lock_guard lock(transfers_mutex_);
        while (!video_.waiting.empty()) {
            ++video_.flushed;
            discard_video_locked(video_.waiting.front(), -ECONNRESET);
        }
        video_wake_.notify_one();
    }
    if (video_worker_.joinable()) video_worker_.join();
}

void LibusbDeviceHandler::discard_video_locked(libusb_callback_args* cb, int error,
                                               std::optional<std::uint32_t> unlink) {
    if (cb->video_queued)
        std::erase(video_.waiting, cb);
    transfers_.erase(cb->seqnum);
    if (!client_disconnection) {
        if (unlink)
            responder->submit_ret_unlink(UsbIpResponse::UsbIpRetUnlink::create_ret_unlink(*unlink, error));
        else
            responder->submit_ret_submit(UsbIpResponse::UsbIpRetSubmit::create_ret_submit_with_status_and_no_data(
                cb->seqnum, error, 0));
    }
    cb->transfer.reset();
    if (!callback_args_pool_.free(cb)) delete cb;
    decrement_pending_and_notify();
}

void LibusbDeviceHandler::run_video_queue() {
    std::unique_lock lock(transfers_mutex_);
    while (!client_disconnection) {
        if (video_.waiting.empty() || video_.paused) {
            video_wake_.wait(lock);
            continue;
        }
        auto* cb = video_.waiting.front();
        const auto deadline = cb->video_arrival + std::chrono::microseconds(video_.waiting_us);
        if (VideoClock::now() >= deadline) {
            ++video_.expired;
            discard_video_locked(cb, -ETIMEDOUT);
        } else if (video_.active < video_.cap) {
            video_.waiting.erase(video_.waiting.begin());
            cb->video_queued = false;
            submit_video_locked(cb);
        } else {
            video_wake_.wait_until(lock, deadline);
        }
    }
}

void LibusbDeviceHandler::accept_video(libusb_callback_args* cb, libusb_transfer* trx,
                                       const UsbIpCommand::UsbIpCmdSubmit& command) {
    std::lock_guard lock(transfers_mutex_);
    cb->video_arrival = VideoClock::now();
    if (video_.last_arrival != VideoClock::time_point{})
        video_.arrival.note(cb->video_arrival - video_.last_arrival);
    video_.last_arrival = cb->video_arrival;
    if (++video_.requests == 1)
        SPDLOG_INFO("KM6Q geometry bytes={} packets={} windows_interval={} windows_start={} flags=0x{:x}",
                    trx->length, trx->num_iso_packets, command.interval, command.start_frame, command.transfer_flags);
    if (!video_.cap) {
        submit_video_locked(cb);
    } else if (video_.paused || video_.active + video_.waiting.size() >= video_.budget) {
        ++video_.full;
        discard_video_locked(cb, -EAGAIN);
    } else {
        cb->video_queued = true;
        video_.waiting.push_back(cb);
        video_.peak_wait = std::max(video_.peak_wait, static_cast<unsigned int>(video_.waiting.size()));
        video_wake_.notify_one();
    }
    if ((video_.requests % 4096) == 0) log_video_locked("observe");
}

void LibusbDeviceHandler::submit_video_locked(libusb_callback_args* cb) {
    auto* trx = static_cast<libusb_transfer*>(cb->transfer.get());
    cb->video_submit = VideoClock::now();
    const auto waited = std::chrono::duration_cast<std::chrono::microseconds>(cb->video_submit - cb->video_arrival).count();
    video_.max_wait_us = std::max(video_.max_wait_us, waited);
    const auto take_errno = device_handler_config.take_iso_submit_errno;
    if (take_errno) take_errno();
    cb->video_submitted = true;
    const int result = libusb_submit_transfer(trx);
    const int submit_errno = take_errno ? take_errno() : 0;
    if (result == 0) {
        ++video_.accepted;
        ++iso_diagnostics.submitted;
        if (++video_.active > video_.peak) video_.peak = video_.active;
        if (video_.cap && video_.last_reap != VideoClock::time_point{}) {
            const auto refill = std::chrono::duration_cast<std::chrono::microseconds>(cb->video_submit - video_.last_reap).count();
            video_.max_refill_us = std::max(video_.max_refill_us, refill);
            video_.last_reap = {};
        }
        return;
    }
    ++video_.failed;
    ++iso_diagnostics.failed;
    if (submit_errno == ENOMEM && ++video_.enomem == 1)
        SPDLOG_WARN("KM6Q first ENOMEM active={} waiting={}", video_.active, video_.waiting.size());
    if (result == LIBUSB_ERROR_NO_DEVICE) device_removed = true;
    discard_video_locked(cb, -EPIPE);
}

void LibusbDeviceHandler::video_reaped(libusb_callback_args& cb, const libusb_transfer& transfer) {
    std::lock_guard lock(transfers_mutex_);
    if (video_.active) --video_.active;
    ++video_.returned;
    if (transfer.status == LIBUSB_TRANSFER_COMPLETED) {
        ++video_.completed;
        video_.completion.note(VideoClock::now() - cb.video_submit);
    }
    if (transfer.status == LIBUSB_TRANSFER_CANCELLED) ++video_.cancelled;
    video_.packets += transfer.num_iso_packets;
    for (int i = 0; i < transfer.num_iso_packets; ++i) {
        const auto& packet = transfer.iso_packet_desc[i];
        if (packet.status == LIBUSB_TRANSFER_COMPLETED) {
            ++video_.packets_ok;
            video_.payload_bytes += packet.actual_length;
        }
    }
    if (!video_.waiting.empty()) video_.last_reap = VideoClock::now();
    video_wake_.notify_one();
}

void LibusbDeviceHandler::reset_video_interface(bool changing) {
    std::lock_guard lock(transfers_mutex_);
    video_.paused = changing;
    if (changing) {
        while (!video_.waiting.empty()) {
            ++video_.flushed;
            discard_video_locked(video_.waiting.front(), -ECONNRESET);
        }
    }
    video_wake_.notify_one();
}

void LibusbDeviceHandler::log_video_locked(const char* phase) noexcept {
    try {
        const auto p95 = video_.completion.percentile(95);
        if (!video_.cap && std::string_view(phase) == "closed" && video_.peak && p95) {
            std::lock_guard lock(calibration_lock);
            calibrated_depth = video_.peak;
            calibrated_completion_ms = p95;
        }
        SPDLOG_INFO("KM6Q phase={} session={} cap={} budget={} deadline_us={} req={} accepted={} failed={} enomem={} "
                    "reap={} status0={} cancelled={} packets={} packets_ok={} payload={} active={} peak={} waiting={} "
                    "peak_wait={} full={} expired={} queued_unlink={} flushed={} wait_max_us={} refill_max_us={} "
                    "arrival_p50_ms={} arrival_p95_ms={} complete_p95_ms={}",
                    phase, iso_diagnostics.session, video_.cap, video_.budget, video_.waiting_us, video_.requests,
                    video_.accepted, video_.failed, video_.enomem, video_.returned, video_.completed, video_.cancelled,
                    video_.packets, video_.packets_ok, video_.payload_bytes, video_.active, video_.peak, video_.waiting.size(),
                    video_.peak_wait, video_.full, video_.expired, video_.unlinked, video_.flushed, video_.max_wait_us,
                    video_.max_refill_us, video_.arrival.percentile(50), video_.arrival.percentile(95), p95);
    } catch (...) {
        // Diagnostic reporting must not interrupt shutdown or transfer recovery.
    }
}

void LibusbDeviceHandler::video_control(const libusb_transfer& transfer) noexcept {
    if (transfer.status != LIBUSB_TRANSFER_COMPLETED || !transfer.buffer) return;
    const auto* setup = transfer.buffer;
    if ((setup[0] != 0x21 && setup[0] != 0xa1) || setup[2] != 0 ||
        (setup[3] != 1 && setup[3] != 2) || setup[4] != 1 || setup[5] != 0)
        return;
    const int requested = setup[6] | (setup[7] << 8);
    const int length = (setup[0] & 0x80) ? std::min(requested, transfer.actual_length) : requested;
    if (length < 26 || transfer.length < LIBUSB_CONTROL_SETUP_SIZE + length) return;
    const auto* data = setup + LIBUSB_CONTROL_SETUP_SIZE;
    const auto le32 = [](const unsigned char* p) {
        return std::uint32_t(p[0]) | (std::uint32_t(p[1]) << 8) |
               (std::uint32_t(p[2]) << 16) | (std::uint32_t(p[3]) << 24);
    };
    try {
        SPDLOG_INFO("KM6Q UVC selector={} request=0x{:02x} direction={} length={} format={} frame={} interval_100ns={} frame_bytes={} payload_bytes={}",
                    setup[3], setup[1], (setup[0] & 0x80) ? "in" : "out", length,
                    data[2], data[3], le32(data + 4), le32(data + 18), le32(data + 22));
    } catch (...) {
    }
}

