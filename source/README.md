# Storage Sources

Parquet readers accept any `io.ReaderAt` together with its size in bytes, and writers accept any `io.Writer`, so `*os.File`, `*bytes.Reader`, `*bytes.Buffer`, `io.SectionReader`, and `mime/multipart.File` work without wrapper packages.

Remote and cloud storage adapters live under `source/` and return a concrete `*Reader` (implementing `io.ReaderAt`, `parquet.ReaderAtContext`, `io.Closer`, `parquet.CloserContext`, and `Size() int64`) and, except for HTTP, a concrete `*Writer` (implementing `io.Writer`, `parquet.WriterContext`, `io.Closer`, and `parquet.CloserContext`). Readers and writers detect the optional context interfaces declared in the root `parquet` package:

```go
type ReaderAtContext interface {
    ReadAtContext(ctx context.Context, p []byte, off int64) (int, error)
}

type WriterContext interface {
    WriteContext(ctx context.Context, p []byte) (int, error)
}

type CloserContext interface {
    CloseContext(ctx context.Context) error
}
```

Reader cleanup runs even when the close context is canceled. S3 loads default AWS configuration with each constructor’s context. Supply a shared config or client to avoid repeated lookups. Canceling a blocked S3 or Azure `WriteContext` closes the pipe and cancels the SDK upload, including in-flight requests. The write waits for both cancellation steps before returning, so a subsequent `Close` cannot signal a successful end of input. The constructor context remains usable. Close the writer and create a new one to retry.

Each adapter has one `NewReader(ctx, ...)` constructor and, except HTTP, one `NewWriter(ctx, ...)` constructor. Adapters that take settings accept typed `With*` options. Callers own any handle they pass to `parquet.NewReader`, `parquet.NewColumnReader`, or a writer constructor; closing the Parquet reader or writer does not close it. On cloud adapters, clients passed via `WithClient` / `WithReadClient` / `WithWriteClient` remain owned by the caller, while default constructors own and close the client they create.

For S3 reads, pass an AWS SDK for Go v2 `*s3.Client` or a [custom client](s3/reader_test.go) with matching `HeadObject` and `GetObject` methods to `WithReadClient`. The reader rejects nil clients, including typed nil values. The client interface is unexported; to name it in your code, declare the two methods in a local interface.

Available adapters:

* `source/http` (HTTP/HTTPS range reader, read-only, standalone sub-module)
* `source/s3` (AWS SDK v2, standalone sub-module)
* `source/gcs` (Google Cloud Storage, standalone sub-module)
* `source/azblob` (Azure Blob Storage, standalone sub-module)
* `source/gocloud` (Go CDK `gocloud.dev/blob`, standalone sub-module)
* `source/hdfs` (HDFS with bounded stream pooling, standalone sub-module)
* `source/swift` (OpenStack Swift with bounded concurrency and ETag validation, standalone sub-module)

## Google Cloud Storage

`gcs.NewReader(ctx, bucket, object, opts...)` and `gcs.NewWriter(ctx, bucket, object, opts...)` create their own storage client with `storage.NewClient(ctx)` using [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials) and close that client on `Close`. To supply your own client, pass `gcs.WithClient(client)`; caller-supplied clients are left open on `Close`. Use `gcs.WithGeneration(gen)` to pin reads to a specific object generation.

Readers issue independent range requests via `obj.NewRangeReader` and are safe for concurrent `ReadAt` / `ReadAtContext` calls. Writers buffer uploads through `obj.NewWriter`; the object appears when `Close` / `CloseContext` commits the upload, so upload errors such as a missing bucket surface at close. See [example/gcs](../example/gcs) for a round trip.

## HTTP

`source/http` only reads. Plain HTTP has no standard upload a writer could stream to: servers differ between `PUT` and multipart `POST`, and many, such as S3 presigned URLs, need the `Content-Length` before the body, which a Parquet writer only knows at `Close`. To publish a file over HTTP, write it to a local file or a buffer and upload that with your server's protocol, or write to the object store directly with one of the other adapters.

- Request errors omit the username, password, query string (including S3 signatures and session tokens), and fragment from the displayed URL. An unparseable URL appears as `<redacted>`.
- Errors include the escaped object path. Logging the error exposes credentials embedded in that path, such as the bot token in [Telegram file download URLs](https://core.telegram.org/bots/api#getfile).
- Ordinary transport failures retain their cause text.
  - Malformed URLs, rejected redirects, and causes that wrap a `*url.Error` or echo the full `?query` can show a generic diagnostic.
  - Use `errors.Is` and `errors.As` to inspect the original cause. Logging an unwrapped cause or a custom transport’s plain error text may expose credentials.

`http.NewReader(ctx, uri, opts...)` learns the object size from a `Range: bytes=0-0` probe request when it is created. That response must be a `206` whose single `Content-Range` starts at byte 0 and gives a numeric size, and whose `Content-Length`, if present, matches that range. An empty object, which cannot be a Parquet file, therefore fails to open.

- `WithClient` supplies the HTTP client, which stays with the caller.
- Without it, the reader creates its own transport, and `Close` releases that transport's idle connections.
  - The transport copies `http.DefaultTransport`, TLS settings included.
  - If the host replaced `http.DefaultTransport` with another type, such as an instrumentation wrapper, the reader uses net/http's default settings instead. Pass such a transport with `WithClient` to keep it.
  - `WithDedicatedTransport` uses net/http's default settings even when `http.DefaultTransport` can be copied.
- `WithInsecureSkipVerify` turns off certificate verification and keeps the other TLS settings.
- `WithHeaders` adds headers to every request. The reader sets `Range` itself.

Each `ReadAt` / `ReadAtContext` call is stateless and safe for concurrent use:

- The response must be `206 Partial Content` with a single `Content-Range` that starts at the requested offset. Its complete length must be `*` or the size the reader saw when it was created, and its last byte must fall inside that size. The read fails if the response reports a different size or a byte range beyond the probed size.
- The body must be as long as the `Content-Range` says. A `Content-Length` that disagrees fails the read before any bytes are copied. The reader verifies EOF after reading the requested range so truncated or oversized responses fail instead of silently returning corrupt bytes.
- A read at or past EOF returns `io.EOF` without sending a request. A read that crosses EOF requests only the remaining bytes and returns `(n, io.EOF)`.

## Swift

`swiftsource.NewReader(ctx, conn, container, path, opts...)` probes object size and ETag with `HEAD` and caps concurrent range GETs with a bounded semaphore (default 256, configurable via `WithStreamLimit(int32(n))`). Waiting for a slot respects context cancellation.

Every range GET sends `If-Match` and validates the returned ETag and `Content-Range` against the probed metadata so an object overwritten between reads fails rather than mixing versions. Readers require an ETag and reject metadata without one.

## HDFS

`hdfs.NewReader(ctx, addresses, path, opts...)` fetches the file size via `Stat` and maintains a bounded LRU pool of open HDFS streams (default 256, configurable via `WithStreamLimit(int32(n))`). Sequential reads reuse an offset-matching idle stream when available; at capacity the least recently used idle stream is evicted, and waiting for a busy slot respects context cancellation. Configure user or an existing client with `WithUser` and `WithClient`.

An HDFS writer's `Close` makes up to six file-close attempts when the namenode reports pending replication. It waits 100 ms before the first retry and doubles the delay between attempts, for up to 3.1 seconds of backoff per call. `CloseContext` can interrupt these waits. Concurrent callers share the active close sequence. A waiting caller can cancel its own wait. An HDFS close RPC already in progress runs to completion. If replication is still pending, the writer rejects further writes and keeps its client open so the caller can retry `Close` or `CloseContext`.
