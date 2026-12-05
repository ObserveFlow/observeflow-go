# observeflow-go: Go SDK guide

How to report errors and log events from a Go service to the observeflow service. The SDK follows bugsnag-go's API and behaviour closely, so moving a service from Bugsnag is mostly a matter of renaming calls; see [Migrating from Bugsnag](#migrating-from-bugsnag).

Requires Go 1.27. The SDK's only dependencies are `connectrpc.com/connect/v2` and `google.golang.org/protobuf`.

## Install

```sh
go get github.com/ObserveFlow/observeflow-go@latest
```

Releases are tagged `vX.Y.Z`; pin one with `@vX.Y.Z`. Until the first release is tagged, `@latest` takes the newest commit on `main`.

## Quick start

```go
package main

import (
	"os"

	observeflow "github.com/ObserveFlow/observeflow-go"
)

func main() {
	// Must be the first statement in main; see "Crashes".
	observeflow.Configure(observeflow.Configuration{
		APIKey:     os.Getenv("OBSERVEFLOW_API_KEY"),
		Endpoint:   "https://observeflow.internal:8443",
		Service:    "booking-api",
		AppVersion: version,
	})

	// ...
	if err := createBooking(ctx); err != nil {
		observeflow.Notify(err, observeflow.Fields{"operation": "create_booking"})
	}
	observeflow.Info("booking request received", observeflow.Fields{"booking_id": id})
}
```

Every `Configuration` field can also come from a `OBSERVEFLOW_*` environment variable, so the call can be just `observeflow.Configure(observeflow.Configuration{})`. A value set in code wins over the environment.

## Reporting

| Call | Severity | Stack trace | Notes |
|---|---|---|---|
| `observeflow.Notify(err, ...)` | WARNING, handled | yes | Same default as bugsnag-go |
| `observeflow.Error(err, ...)` | ERROR | yes | `Notify` with ERROR as default |
| `observeflow.Warn(msg, ...)` | WARNING | no | Message only, no error type |
| `observeflow.Info(msg, ...)` | INFO | no | Message only, no error type |

The optional arguments can be any of these, in any order:

| Value | Effect |
|---|---|
| `observeflow.SeverityInfo`, `SeverityWarning`, `SeverityError` | Overrides the severity |
| `observeflow.Fields{"key": value}` | Adds attributes. Several `Fields` are merged; later ones win. |
| `observeflow.ErrorClass{Name: "BookingError"}` | Overrides the error type |
| `observeflow.Message{Text: "..."}` | Overrides the message |

Any other type is ignored, and the SDK logs a line saying so.

**Fields:**
- Values are sent as strings, integers, floating-point numbers or booleans.
- `time.Time` becomes an RFC 3339 string and `time.Duration` a string such as `1.5s`.
- Anything else is formatted with `fmt.Sprint`.
- Fields are copied when you call, so changing the map afterwards has no effect.
- **Limits:** the service rejects an event with more than 100 fields or with a key that is empty or longer than 128 bytes. So the error itself is never lost, the SDK trims fields to fit before sending:
  - a field with an empty key is dropped;
  - a longer key is cut to 128 bytes (if the cut key is already taken, the field is dropped);
  - past 100 fields, the keys that sort last are dropped.
  
  Redaction runs before keys are cut, so a cut key never exposes a filtered value. Trimming is logged at most once every 10 seconds.

**Shared defaults:** `observeflow.New(rawData...)` returns a `*Notifier` that adds the same arguments to every event. It has the same methods as the package, for example `n := observeflow.New(observeflow.Fields{"component": "billing"})`.

**Return value:** the calls return an error only when nothing will be sent:
- a nil error or empty message;
- the SDK isn't configured;
- it's shutting down.

A full queue drops the event and returns nil, as bugsnag-go does. With `Synchronous`, the error from the request is returned.

## What is sent

For each event:
- **Identity:** a UUIDv7 `event_id` and the time of the call.
- **Classification:** severity, and whether it was unhandled.
- **Content:**
  - the message;
  - the error type, which is the Go type of the error you passed, such as `*fs.PathError`;
  - a stack trace;
  - the error's causes;
  - your fields.

Each request also carries the service, environment, app version, hostname, operating system, Go version and SDK version. When a `context.Context` with an OpenTelemetry span is passed, the event also carries its trace and span IDs.

**Causes.** Every error in the `Unwrap()` chain becomes a cause, with its own type and message, outermost first. For `errors.Join` the chain follows the first error. At most 32 causes are sent.

**Stack traces:**
- The stack is recorded where you call `Notify` or `Error`, up to 50 frames, without the SDK's own frames.
- If the error carries its own stack, that stack is used instead. Errors carry one through a `Callers() []uintptr` method (as bugsnag-go's errors do) or a `StackTrace()` method (as `github.com/pkg/errors` errors do).
- Causes keep their own stacks the same way.
- `ProjectPackages` decides which frames are marked as your code.
- File paths are shortened: `SourceRoot` is removed, and paths under the module cache or standard library start at the package path.

**Sensitive data.** The value of any field whose key contains one of `ParamsFilters`, ignoring case, is replaced with `[FILTERED]` before it leaves the process.
- **Defaults:** `password`, `passwd`, `secret`, `token`, `authorization`, `cookie`, `api_key`, `apikey` and `credential`.
- **Limit:** messages and error texts are not filtered, so don't put secrets or personal data in them.

**Invalid UTF-8** in messages and fields is replaced, because protobuf can't carry it.

## Traces and metrics

ObserveFlow receives traces and metrics in OpenTelemetry's protocol, so use the OpenTelemetry Go SDK and any of its instrumentation libraries (`otelhttp`, `otelgrpc`, database drivers). `observeflowotel` sets it up with your ObserveFlow configuration:

```go
import "github.com/ObserveFlow/observeflow-go/observeflowotel"

cfg := observeflow.Configuration{Service: "booking-api", AppVersion: version, MainContext: ctx}
observeflow.Configure(cfg)
shutdown, err := observeflowotel.Start(ctx, cfg) // reads OBSERVEFLOW_* variables for empty fields
if err != nil {
	log.Fatal(err)
}
defer shutdown(context.Background())

http.ListenAndServe(addr, observeflow.Handler(otelhttp.NewHandler(mux, "server")))
```

`Start`:
- sets the global tracer provider, meter provider and W3C trace context propagator;
- exports over OTLP/gRPC to `Endpoint` with the API key;
- reports Go runtime metrics (memory, goroutines) and process CPU time, unless `Options.NoRuntimeMetrics` is set;
- exports counters and histograms as deltas.

**Linking errors to traces.** Pass the request's `context.Context` when reporting. The event then carries the trace and span IDs of the span in it, and shows on that trace:

```go
observeflow.Error(err, ctx, observeflow.Fields{"booking_id": id})
```

`Handler` passes the request's context for panics, so crashes link to their trace too.

## Crashes

### The crash monitor

On Linux and macOS, the first `Configure` starts crash reporting the way bugsnag-go does:
1. The program runs itself a second time as a monitor process.
2. The program's standard error goes through the monitor, which copies everything to the real standard error.
3. When the program dies with a Go crash report (`panic: ...` or `fatal error: ...`), the monitor sends it as an unhandled ERROR event, with the crashing goroutine's stack.

The program's output and exit code are unchanged.

**What this means for your code:**
- **Call `Configure` first in `main`.** The monitor process runs `main` until it reaches `Configure`, so anything before it runs twice. The monitor's standard output is discarded.
- **Ignored signals.** The monitor ignores Ctrl-C and SIGTERM and exits when the program does. Stopping a service with systemd or Ctrl-C is therefore unaffected.
- **If the monitor dies** (for example, killed by the out-of-memory killer), the program gets its standard error back. Crashes are then no longer reported, and the SDK logs a line saying so.
- **Test binaries** never start the monitor; neither does Windows.
- **To turn it off,** set `PanicHandler: func() {}`, or `OBSERVEFLOW_DISABLE_PANIC_HANDLER=1`.

### Recovering panics yourself

```go
defer observeflow.AutoNotify() // report as unhandled ERROR, then keep panicking
defer observeflow.Recover()    // report as handled WARNING and stop the panic
```

Both must be deferred directly; calling them inside another deferred function does nothing.
- **`AutoNotify`** sends the event before the panic continues. If the panic then crashes the program, the crash monitor reports it again, so you get two events.
- **`Recover`** queues its event like `Notify`.

### HTTP handlers

net/http recovers panics in handlers itself, so they never crash the program and the monitor never sees them. Wrap your handler to report them:

```go
http.ListenAndServe(":8080", observeflow.Handler(mux))
```

The middleware sends an unhandled ERROR and then panics again, so net/http still logs the panic and closes the connection. `http.ErrAbortHandler` is not reported.

## Delivery

- **Background sending:** events go into an in-memory queue of 100 (`QueueSize`). One goroutine sends them, one request per event.
- **Full queue:** new events are dropped; the SDK logs this at most every 10 seconds.
- **No retries:** each request has `RequestTimeout` (5 s), and a failed request is logged and the event lost, as with Bugsnag.
- **Synchronous mode:** `Synchronous: true` sends each event inside the call and returns the error. That suits command-line tools and tests.
- **On exit:** events still queued when the program exits are lost. To send them on shutdown, pass a context to `Configuration.MainContext` and cancel it. New events are then refused, and the queue is sent in the background, so give it a moment before exiting:

  ```go
  ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
  defer stop()
  observeflow.Configure(observeflow.Configuration{MainContext: ctx /* ... */})
  ```

- **Counters:** `observeflow.Stats()` returns counts of events that were sent, failed, dropped and rejected by the service. Export them to your own metrics if you need to watch for loss.
- **Transport:** events go over gRPC on HTTP/2, using TLS for `https://` endpoints. `http://` endpoints are for local development; the SDK logs a warning if one is used with the `production` environment. To trust a private certificate authority, set `Transport` to an `*http.Transport` with your `TLSClientConfig` and HTTP/2 enabled.

## Configuration

| Field | Environment variable | Default | Meaning |
|---|---|---|---|
| `APIKey` | `OBSERVEFLOW_API_KEY` | — (required) | The project's API key, from `observeflow keygen` |
| `Endpoint` | `OBSERVEFLOW_ENDPOINT` | — (required) | Service URL, such as `https://observeflow.internal:8443` |
| `Service` | `OBSERVEFLOW_SERVICE` | — (required) | 1 to 100 letters, digits, `.`, `_` or `-` |
| `Environment` | `OBSERVEFLOW_ENVIRONMENT` | `production` | Bugsnag's `ReleaseStage` |
| `AppVersion` | `OBSERVEFLOW_APP_VERSION` | — | |
| `Hostname` | `OBSERVEFLOW_HOSTNAME` | `os.Hostname()` | |
| `EnabledEnvironments` | `OBSERVEFLOW_ENABLED_ENVIRONMENTS` | all | Only these environments send events (comma-separated in the variable) |
| `ProjectPackages` | `OBSERVEFLOW_PROJECT_PACKAGES` | `main*` | Patterns for your packages; `github.com/acme/app/**` matches the package and everything below it |
| `SourceRoot` | `OBSERVEFLOW_SOURCE_ROOT` | `$GOPATH/src` if set | Removed from file paths |
| `ParamsFilters` | `OBSERVEFLOW_PARAMS_FILTERS` | see above | |
| `PanicHandler` | `OBSERVEFLOW_DISABLE_PANIC_HANDLER=1` | crash monitor | Runs once at the end of the first `Configure` |
| `Synchronous` | `OBSERVEFLOW_SYNCHRONOUS=1` | `false` | |
| `MainContext` | — | — | See [Delivery](#delivery) |
| `Logger` | — | the `log` package | Receives the SDK's own messages, prefixed `observeflow:` |
| `Transport` | — | HTTP/2 transport | |
| `QueueSize` | `OBSERVEFLOW_QUEUE_SIZE` | `100` | Read by the first `Configure` only |
| `RequestTimeout` | `OBSERVEFLOW_REQUEST_TIMEOUT` | `5s` | |

**Calling `Configure` again** replaces the fields you set and keeps the rest.

**When configuration is invalid** (for example, no API key), the SDK logs the problem once, drops events and counts them as dropped. It never stops your program.

## Migrating from Bugsnag

| bugsnag-go | observeflow-go |
|---|---|
| `bugsnag.Configure(bugsnag.Configuration{...})` | `observeflow.Configure(observeflow.Configuration{...})` |
| `APIKey`, `AppVersion`, `Hostname`, `ProjectPackages`, `SourceRoot`, `ParamsFilters`, `PanicHandler`, `Synchronous`, `MainContext`, `Logger`, `Transport` | Same names |
| `Endpoints.Notify` | `Endpoint` |
| `ReleaseStage` | `Environment` |
| `EnabledReleaseStages` / `NotifyReleaseStages` | `EnabledEnvironments` |
| — | `Service` (required; Bugsnag has projects only) |
| `AppType`, `AutoCaptureSessions` | Not supported; there are no sessions |
| `bugsnag.Notify(err, ...)` | `observeflow.Notify(err, ...)` |
| `bugsnag.MetaData{"tab": {"k": v}}` | `observeflow.Fields{"k": v}`. Fields are flat; there are no tabs. |
| `bugsnag.SeverityError` and friends | `observeflow.SeverityError` and friends |
| `bugsnag.ErrorClass{Name: ...}` | `observeflow.ErrorClass{Name: ...}` |
| `bugsnag.User`, `bugsnag.Context`, `context.Context`, `*http.Request` arguments | Not supported; ignored with a log line |
| `bugsnag.AutoNotify`, `bugsnag.Recover`, `bugsnag.Handler`, `bugsnag.HandlerFunc` | Same names |
| `bugsnag.New(...)` | `observeflow.New(...)` |
| `BUGSNAG_*` environment variables | `OBSERVEFLOW_*` environment variables |

**Deliberate differences:**
- **Request timeout:** every request has one (5 s).
- **Invalid UTF-8** is replaced instead of being sent.
- **Configure twice:** calling `Configure` twice is safe; bugsnag-go starts a second delivery goroutine.
- **The crash monitor** is the SDK's own rather than `bugsnag/panicwrap`:
  - it survives shutdown signals;
  - it hands standard error back if it dies;
  - it lets crash output through as it happens.
- **Message-only events:** `Info`, `Warn` and `Error` exist for events with no error value.

### Running both SDKs during the pilot

A service can report to Bugsnag and to the observeflow at the same time; configure both at the start of `main`. This was tested with bugsnag-go v2.6.4, configuring the two in each order and then crashing:

| Setup | Exit code | Crash in standard error | ObserveFlow events | Bugsnag events |
|---|---|---|---|---|
| observeflow-go only | 2 | once | 1 | — |
| bugsnag-go only | 2 | once | — | 1 |
| observeflow-go, then bugsnag-go | 2 | once | 1 | 1 |
| bugsnag-go, then observeflow-go | 2 | once | 1 | 1 |

Getting one event each needs the SDK's coexistence handling. Without it, each SDK's monitor process starts the other's monitor too, and whichever SDK was configured first reports every crash twice. observeflow-go therefore:
- doesn't start a monitor inside bugsnag-go's monitor process;
- starts its own monitor with `BUGSNAG_DISABLE_PANIC_HANDLER=1` and `BUGSNAG_AUTO_CAPTURE_SESSIONS=0`, so bugsnag-go starts neither a monitor nor a session inside it.

Handled events (`Notify` and friends) are independent; call both SDKs.
