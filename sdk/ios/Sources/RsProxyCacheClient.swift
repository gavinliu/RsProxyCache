import Foundation
@_implementationOnly import RsProxyCacheCore
#if canImport(UIKit)
import UIKit
#endif

public let RsProxyCacheErrorDomain = "cn.gavinliu.rsproxycache"

@objc public enum RsProxyCacheLogLevel: Int {
    case error = 1
    case warn = 2
    case info = 3
    case debug = 4

    fileprivate var rawName: String {
        switch self {
        case .error: return "ERROR"
        case .warn: return "WARN"
        case .info: return "INFO"
        case .debug: return "DEBUG"
        }
    }
}

@objcMembers public final class RsProxyCacheClient: NSObject {
    public static let shared = RsProxyCacheClient()

    private let events = ListenerSlot()
    private let logs = ListenerSlot()
#if canImport(UIKit)
    private let lifecycle = LifecycleCoordinator()
#endif

    private override init() { super.init() }

    @objc(startWithDirectory:capacityBytes:originHosts:originHeaders:cacheScope:error:)
    public func start(
        directory: String,
        capacityBytes: UInt64,
        originHosts: [String],
        originHeaders: [String: [String: String]]? = nil,
        cacheScope: String? = nil
    ) throws {
        guard !directory.utf8.contains(0), cacheScope?.utf8.contains(0) != true,
              originHosts.allSatisfy({ !$0.contains(",") && !$0.utf8.contains(0) }) else {
            throw proxyError("Invalid cache directory, scope or origin host")
        }
        let headers: String?
        if let originHeaders = originHeaders, !originHeaders.isEmpty {
            do {
                let data = try JSONSerialization.data(withJSONObject: originHeaders)
                headers = String(decoding: data, as: UTF8.self)
            } catch {
                throw proxyError("Could not encode origin headers: \(error.localizedDescription)")
            }
        } else {
            headers = nil
        }
        let result = directory.withCString { directory in
            originHosts.joined(separator: ",").withCString { hosts in
                withOptionalCString(headers) { headers in
                    withOptionalCString(cacheScope) { scope in
                        rpc_start(directory, capacityBytes, hosts, headers, scope)
                    }
                }
            }
        }
        if let message = takeString(result) { throw proxyError(message) }
#if canImport(UIKit)
        lifecycle.activate()
#endif
    }

    @objc(playbackUrlForSource:)
    public func playbackUrl(for source: String) -> String? {
        sourceCall(source, rpc_playback_url)
    }

    @objc(cacheStatusForSource:)
    public func cacheStatus(for source: String) -> String? {
        sourceCall(source, rpc_cache_status)
    }

    public func startDownload(source: String, bandwidth: UInt64 = 0) -> String? {
        sourceCall(source) { rpc_download_start($0, bandwidth) }
    }

    public func downloadProgress(for source: String) -> String? {
        sourceCall(source, rpc_download_progress)
    }

    public func cancelDownload(for source: String) -> String? {
        sourceCall(source, rpc_download_cancel)
    }

    public func setMetricsIntervalMs(_ intervalMs: UInt32) throws {
        if let message = takeString(rpc_set_metrics_interval_ms(intervalMs)) {
            throw proxyError(message)
        }
    }

    @objc(setEventListener:callbackQueue:error:)
    public func setEventListener(_ listener: @escaping (String) -> Void, callbackQueue: DispatchQueue? = nil) throws {
        try events.register(listener, queue: callbackQueue) { rpc_set_event_callback($0, $1) }
    }

    public func clearEventListener(completion: (() -> Void)? = nil) {
        events.clear(completion) { rpc_clear_event_callback($0, $1) }
    }

    @objc(setLogListenerWithMinimumLevel:callbackQueue:listener:error:)
    public func setLogListener(
        minimumLevel: RsProxyCacheLogLevel,
        callbackQueue: DispatchQueue? = nil,
        listener: @escaping (String) -> Void
    ) throws {
        try logs.register(listener, queue: callbackQueue) { callback, context in
            minimumLevel.rawName.withCString { rpc_set_log_callback($0, callback, context) }
        }
    }

    public func clearLogListener(completion: (() -> Void)? = nil) {
        logs.clear(completion) { rpc_clear_log_callback($0, $1) }
    }

    /// Clears the specified scope after closing the proxy. Run on a background queue.
    public func clearAllCache(directory: String, cacheScope: String? = nil) throws {
        guard !directory.utf8.contains(0), cacheScope?.utf8.contains(0) != true else {
            throw proxyError("Invalid cache directory or scope")
        }
        let result = directory.withCString { directory in
            withOptionalCString(cacheScope) { scope in
                rpc_clear_all_cache(directory, scope)
            }
        }
        if let message = takeString(result) { throw proxyError(message) }
    }

    public func close() {
#if canImport(UIKit)
        lifecycle.deactivateAndDrain()
#endif
        rpc_close()
    }
}

private func proxyError(_ message: String) -> NSError {
    NSError(domain: RsProxyCacheErrorDomain, code: 1, userInfo: [NSLocalizedDescriptionKey: message])
}

private func takeString(_ pointer: UnsafeMutablePointer<CChar>?) -> String? {
    guard let pointer = pointer else { return nil }
    defer { rpc_free_string(pointer) }
    return String(cString: pointer)
}

private func sourceCall(_ source: String, _ operation: (UnsafePointer<CChar>) -> UnsafeMutablePointer<CChar>?) -> String? {
    guard !source.utf8.contains(0) else { return nil }
    return takeString(source.withCString(operation))
}

private func withOptionalCString<T>(_ value: String?, _ operation: (UnsafePointer<CChar>?) -> T) -> T {
    guard let value = value else { return operation(nil) }
    return value.withCString { operation($0) }
}

private typealias NativeCallback = @convention(c) (UnsafePointer<CChar>, UnsafeMutableRawPointer?) -> Void
private typealias NativeCleared = @convention(c) (UnsafeMutableRawPointer?) -> Void

private final class CallbackBox {
    private let condition = NSCondition()
    private var listener: ((String) -> Void)?
    private let queue: DispatchQueue?
    private var pending: String?

    init(_ listener: @escaping (String) -> Void, queue: DispatchQueue?) {
        self.listener = listener
        self.queue = queue
    }

    func deactivate() {
        condition.lock()
        listener = nil
        pending = nil
        condition.signal()
        condition.unlock()
    }

    func receive(_ message: String) {
        condition.lock()
        guard let listener = listener else {
            condition.unlock()
            return
        }
        guard let queue = queue else {
            condition.unlock()
            listener(message)
            return
        }
        pending = message
        queue.async { [weak self] in self?.deliverPending() }
        // The native dispatcher is serial. Keep queued messages in its bounded queue.
        while pending != nil {
            condition.wait()
        }
        condition.unlock()
    }

    private func deliverPending() {
        condition.lock()
        let message = pending
        let callback = listener
        condition.unlock()
        if let message = message {
            callback?(message)
        }

        condition.lock()
        pending = nil
        condition.signal()
        condition.unlock()
    }
}

private final class ListenerSlot {
    private let lock = NSLock()
    private var context: UnsafeMutableRawPointer?
    private var clearing = false
    private var completions: [() -> Void] = []

    private final class ClearBox {
        let slot: ListenerSlot
        let context: UnsafeMutableRawPointer

        init(slot: ListenerSlot, context: UnsafeMutableRawPointer) {
            self.slot = slot
            self.context = context
        }
    }

    func register(
        _ listener: @escaping (String) -> Void,
        queue: DispatchQueue?,
        native: (NativeCallback, UnsafeMutableRawPointer) -> UnsafeMutablePointer<CChar>?
    ) throws {
        lock.lock()
        defer { lock.unlock() }
        guard context == nil, !clearing else {
            throw proxyError("A listener is already registered or clearing")
        }
        let retained = Unmanaged.passRetained(CallbackBox(listener, queue: queue))
        let pointer = retained.toOpaque()
        if let message = takeString(native({ json, context in
            guard let context = context else { return }
            let box = Unmanaged<CallbackBox>.fromOpaque(context).takeUnretainedValue()
            box.receive(String(cString: json))
        }, pointer)) {
            retained.release()
            throw proxyError(message)
        }
        context = pointer
    }

    func clear(_ completion: (() -> Void)?, native: (NativeCleared, UnsafeMutableRawPointer) -> Void) {
        lock.lock()
        if clearing {
            if let completion = completion { completions.append(completion) }
            lock.unlock()
            return
        }
        guard let pointer = context else {
            lock.unlock()
            completion?()
            return
        }
        context = nil
        clearing = true
        if let completion = completion { completions.append(completion) }
        lock.unlock()

        Unmanaged<CallbackBox>.fromOpaque(pointer).takeUnretainedValue().deactivate()
        let clearContext = Unmanaged.passRetained(ClearBox(slot: self, context: pointer))
        native({ context in
            guard let context = context else { return }
            let clear = Unmanaged<ClearBox>.fromOpaque(context).takeRetainedValue()
            Unmanaged<CallbackBox>.fromOpaque(clear.context).release()
            clear.slot.finishClear()
        }, clearContext.toOpaque())
    }

    private func finishClear() {
        lock.lock()
        clearing = false
        let pending = completions
        completions.removeAll()
        lock.unlock()
        for completion in pending { completion() }
    }
}

#if canImport(UIKit)
private final class LifecycleCoordinator {
    private struct BackgroundTaskSlot {
        var id: UIBackgroundTaskIdentifier = .invalid
        var generation: UInt64 = 0
    }

    private let lock = NSLock()
    private let lifecycleQueue = DispatchQueue(label: "cn.gavinliu.rsproxycache.lifecycle")
    private var active = false
    private var observersInstalled = false
    private var generation: UInt64 = 0
    private var backgroundTask = BackgroundTaskSlot()

    func activate() {
        let needsInstall: Bool
        let actGen: UInt64
        lock.lock()
        active = true
        generation &+= 1
        actGen = generation
        needsInstall = !observersInstalled
        if needsInstall {
            observersInstalled = true
        }
        lock.unlock()

        runOnMain { [weak self] in
            guard let self = self else { return }
            if needsInstall {
                self.installObservers()
            }
            guard self.isCurrentGeneration(actGen) else { return }
            if UIApplication.shared.applicationState == .background {
                self.handleDidEnterBackground()
            }
        }
    }

    func deactivateAndDrain() {
        lock.lock()
        active = false
        generation &+= 1
        lock.unlock()

        runOnMain { [weak self] in
            self?.endBackgroundTaskOnMain()
        }
        lifecycleQueue.sync {}
    }

    private func runOnMain(_ work: @escaping () -> Void) {
        if Thread.isMainThread {
            work()
        } else {
            DispatchQueue.main.async(execute: work)
        }
    }

    private func installObservers() {
        let center = NotificationCenter.default
        center.addObserver(
            forName: UIApplication.didEnterBackgroundNotification,
            object: nil,
            queue: .main
        ) { [weak self] _ in
            self?.handleDidEnterBackground()
        }
        center.addObserver(
            forName: UIApplication.willEnterForegroundNotification,
            object: nil,
            queue: .main
        ) { [weak self] _ in
            self?.resumeIfNeeded()
        }
    }

    private func handleDidEnterBackground() {
        lock.lock()
        guard active else {
            lock.unlock()
            return
        }
        generation &+= 1
        let bgGen = generation
        lock.unlock()

        rpc_mark_listener_check_needed()

        endBackgroundTaskOnMain()
        let task = UIApplication.shared.beginBackgroundTask(withName: "RsProxyCacheListenerKeepAlive") { [weak self] in
            guard let self = self else { return }
            self.lifecycleQueue.sync {
                if self.isCurrentGeneration(bgGen) {
                    rpc_suspend_listener()
                }
            }
            if Thread.isMainThread {
                self.endBackgroundTaskOnMain(matching: bgGen)
            } else {
                DispatchQueue.main.sync {
                    self.endBackgroundTaskOnMain(matching: bgGen)
                }
            }
        }

        if task == .invalid {
            lifecycleQueue.async { [weak self] in
                guard let self = self, self.isCurrentGeneration(bgGen) else { return }
                rpc_suspend_listener()
            }
            return
        }

        lock.lock()
        let stale = backgroundTask.id != .invalid || generation != bgGen || !active
        if !stale {
            backgroundTask = BackgroundTaskSlot(id: task, generation: bgGen)
        }
        lock.unlock()

        if stale {
            UIApplication.shared.endBackgroundTask(task)
        }
    }

    private func resumeIfNeeded() {
        lock.lock()
        guard active else {
            lock.unlock()
            return
        }
        generation &+= 1
        let fgGen = generation
        lock.unlock()

        endBackgroundTaskOnMain()
        lifecycleQueue.async { [weak self] in
            guard let self = self, self.isCurrentGeneration(fgGen) else { return }
            _ = takeString(rpc_resume_listener())
        }
    }

    private func isCurrentGeneration(_ expected: UInt64) -> Bool {
        lock.lock()
        defer { lock.unlock() }
        return active && generation == expected
    }

    private func endBackgroundTaskOnMain(matching expectedGeneration: UInt64? = nil) {
        lock.lock()
        let task: UIBackgroundTaskIdentifier
        if let expectedGeneration = expectedGeneration, backgroundTask.generation != expectedGeneration {
            task = .invalid
        } else {
            task = backgroundTask.id
            backgroundTask = BackgroundTaskSlot()
        }
        lock.unlock()

        if task != .invalid {
            UIApplication.shared.endBackgroundTask(task)
        }
    }
}
#endif
