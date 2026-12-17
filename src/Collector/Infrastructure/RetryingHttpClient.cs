using System.Net;

namespace Collector.Infrastructure;

public sealed class RetryingHttpClient(HttpClient client, JsonLogger logger, int maxRetries, int maxBackoffSeconds)
{
    public async Task<Stream> GetStreamAsync(Uri uri, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var response = await client.GetAsync(uri, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
                if (response.IsSuccessStatusCode)
                {
                    try
                    {
                        var stream = await response.Content.ReadAsStreamAsync(cancellationToken);
                        return new ResponseStream(stream, response);
                    }
                    catch
                    {
                        response.Dispose();
                        throw;
                    }
                }

                var retryAfter = response.Headers.RetryAfter?.Delta ?? TimeSpan.Zero;
                var error = new HttpRequestException($"Response status code does not indicate success: {(int)response.StatusCode} ({response.ReasonPhrase}).", null, response.StatusCode);
                error.Data["RetryAfter"] = retryAfter;
                response.Dispose();

                throw error;
            }
            catch (Exception ex) when (IsRetryable(ex) && attempt < maxRetries)
            {
                var retryAfter = ex.Data["RetryAfter"] as TimeSpan? ?? TimeSpan.Zero;
                var delay = retryAfter > TimeSpan.Zero ? retryAfter : TimeSpan.FromSeconds(Math.Min(maxBackoffSeconds, Math.Pow(2, attempt - 1)));
                await logger.WarningAsync("http_retry", new { uri, attempt, delaySeconds = delay.TotalSeconds, error = ex.Message });
                await Task.Delay(delay, cancellationToken);
            }
        }
    }

    private static bool IsRetryable(Exception ex) => ex switch
    {
        HttpRequestException { StatusCode: HttpStatusCode.TooManyRequests } => true,
        HttpRequestException { StatusCode: var status } when status is not null && (int)status >= 500 => true,
        HttpRequestException { StatusCode: null } => true,
        IOException => true,
        TaskCanceledException => true,
        _ => false
    };

    private sealed class ResponseStream(Stream inner, HttpResponseMessage response) : Stream
    {
        public override bool CanRead => inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken token = default) => inner.ReadAsync(buffer, token);
        public override void Flush() => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                try
                {
                    inner.Dispose();
                }
                finally
                {
                    response.Dispose();
                }
            }
            base.Dispose(disposing);
        }

        public override async ValueTask DisposeAsync()
        {
            try
            {
                await inner.DisposeAsync();
            }
            finally
            {
                response.Dispose();
                GC.SuppressFinalize(this);
            }
        }
    }
}
