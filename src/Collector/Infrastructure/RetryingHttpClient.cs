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
                using var response = await client.GetAsync(uri, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
                if (response.IsSuccessStatusCode) return await CopyToMemoryAsync(response, cancellationToken);

                // 404 ошибка не входит в этот список, поэтому retryable будет false
                var retryable = response.StatusCode == HttpStatusCode.TooManyRequests || (int)response.StatusCode >= 500;

                var retryAfter = response.Headers.RetryAfter?.Delta ?? TimeSpan.Zero;
                var error = new HttpRequestException($"Response status code does not indicate success: {(int)response.StatusCode} ({response.ReasonPhrase}).", null, response.StatusCode);
                error.Data["RetryAfter"] = retryAfter;

                // Если ошибку нельзя повторить или попытки исчерпаны — выбрасываем её сразу
                if (!retryable || attempt >= maxRetries)
                {
                    throw error;
                }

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

    private static async Task<Stream> CopyToMemoryAsync(HttpResponseMessage response, CancellationToken token)
    {
        var memory = new MemoryStream();
        await using var input = await response.Content.ReadAsStreamAsync(token);
        await input.CopyToAsync(memory, token);
        memory.Position = 0;
        return memory;
    }
}
