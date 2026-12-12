using System;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Identity.Client;

namespace AdaskoTheBeAsT.Messaging.Webhook;

public sealed class WebhookMessagePublisher : IMessagePublisher
{
    private const string MissingMessageIdPlaceholder = "(none)";

    private readonly IHttpClientFactory _httpClientFactory;
    private readonly string _httpClientName;
    private readonly Uri _endpointUri;
    private readonly WebhookAuthMode _authMode;
    private readonly string? _hmacSecret;
    private readonly string _timestampHeaderName;
    private readonly string _signatureHeaderName;
    private readonly string _messageIdHeaderName;
    private readonly string _correlationIdHeaderName;
    private readonly string _subjectHeaderName;
    private readonly IConfidentialClientApplication? _entraClient;
    private readonly string[]? _entraScopes;
    private readonly TimeProvider _timeProvider;

    public WebhookMessagePublisher(
        WebhookPublisherOptions options,
        IHttpClientFactory httpClientFactory,
        string httpClientName,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(httpClientFactory);
        ArgumentException.ThrowIfNullOrWhiteSpace(httpClientName);

        _endpointUri = options.ValidateAndGetEndpointUri();
        PublisherName = options.PublisherName.Trim();
        _httpClientFactory = httpClientFactory;
        _httpClientName = httpClientName;
        _authMode = options.AuthMode;
        _hmacSecret = options.HmacSecret;
        _timestampHeaderName = string.IsNullOrWhiteSpace(options.TimestampHeaderName)
            ? WebhookHmacSigner.DefaultTimestampHeaderName
            : options.TimestampHeaderName.Trim();
        _signatureHeaderName = string.IsNullOrWhiteSpace(options.SignatureHeaderName)
            ? WebhookHmacSigner.DefaultSignatureHeaderName
            : options.SignatureHeaderName.Trim();
        _messageIdHeaderName = string.IsNullOrWhiteSpace(options.MessageIdHeaderName)
            ? "X-Message-Id"
            : options.MessageIdHeaderName.Trim();
        _correlationIdHeaderName = string.IsNullOrWhiteSpace(options.CorrelationIdHeaderName)
            ? "X-Correlation-Id"
            : options.CorrelationIdHeaderName.Trim();
        _subjectHeaderName = string.IsNullOrWhiteSpace(options.SubjectHeaderName)
            ? "X-Message-Subject"
            : options.SubjectHeaderName.Trim();
        _timeProvider = timeProvider ?? TimeProvider.System;

        if (_authMode == WebhookAuthMode.EntraClientCredentials)
        {
            _entraClient = ConfidentialClientApplicationBuilder
                .Create(options.EntraClientId!.Trim())
                .WithClientSecret(options.EntraClientSecret!.Trim())
                .WithTenantId(options.EntraTenantId!.Trim())
                .Build();
            _entraScopes = [options.EntraScope!.Trim()];
        }
    }

    public string PublisherName { get; }

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        var bodyBytes = message.Body.ToArray();
        using var request = new HttpRequestMessage(HttpMethod.Post, _endpointUri)
        {
            Content = CreateRequestContent(bodyBytes, message.ContentType),
        };
        ApplyHeaders(request, message);
        await ApplyAuthenticationAsync(request, bodyBytes, cancellationToken).ConfigureAwait(false);

        var client = _httpClientFactory.CreateClient(_httpClientName);
        HttpResponseMessage response;
        try
        {
            response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (HttpRequestException ex)
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Webhook HTTP error while publishing message '{message.MessageId ?? MissingMessageIdPlaceholder}': {ex.Message}",
                ex);
        }
        catch (TaskCanceledException ex) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Webhook request timed out while publishing message '{message.MessageId ?? MissingMessageIdPlaceholder}'.",
                ex);
        }

        using (response)
        {
            ValidateResponse(response, message.MessageId);
        }
    }

    private static ByteArrayContent CreateRequestContent(
        byte[] bodyBytes,
        string? contentType)
    {
        var content = new ByteArrayContent(bodyBytes);
        content.Headers.ContentType = ResolveContentType(contentType);
        return content;
    }

    private static MediaTypeHeaderValue ResolveContentType(string? contentType)
    {
        if (!string.IsNullOrWhiteSpace(contentType)
            && MediaTypeHeaderValue.TryParse(contentType.Trim(), out var parsed))
        {
            return parsed;
        }

        return new MediaTypeHeaderValue("application/json");
    }

    private static bool IsTransientStatusCode(HttpStatusCode statusCode) =>
        statusCode is HttpStatusCode.RequestTimeout
            or HttpStatusCode.TooManyRequests
            or >= HttpStatusCode.InternalServerError;

    private void ValidateResponse(
        HttpResponseMessage response,
        string? messageId)
    {
        if (response.IsSuccessStatusCode)
        {
            return;
        }

        if (IsTransientStatusCode(response.StatusCode))
        {
            throw new TransientBrokerException(
                PublisherName,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Webhook endpoint returned transient HTTP {(int)response.StatusCode} for message '{messageId ?? MissingMessageIdPlaceholder}'."));
        }

        throw new InvalidOperationException(
            string.Create(
                CultureInfo.InvariantCulture,
                $"Webhook endpoint rejected message '{messageId ?? MissingMessageIdPlaceholder}' with HTTP {(int)response.StatusCode}."));
    }

    private void ApplyHeaders(
        HttpRequestMessage request,
        OutboundMessage message)
    {
        if (message.Headers is not null)
        {
            foreach (var pair in message.Headers.Where(static kv => !string.IsNullOrWhiteSpace(kv.Key)
                                                                    && kv.Value is not null
                                                                    && !string.Equals(
                                                                        kv.Key,
                                                                        MessagingHeaderNames.ContentType,
                                                                        StringComparison.OrdinalIgnoreCase)))
            {
                request.Headers.TryAddWithoutValidation(pair.Key.Trim(), pair.Value);
            }
        }

        if (!string.IsNullOrWhiteSpace(message.MessageId))
        {
            request.Headers.TryAddWithoutValidation(_messageIdHeaderName, message.MessageId.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.CorrelationId))
        {
            request.Headers.TryAddWithoutValidation(_correlationIdHeaderName, message.CorrelationId.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.Subject))
        {
            request.Headers.TryAddWithoutValidation(_subjectHeaderName, message.Subject.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.TraceParent))
        {
            request.Headers.TryAddWithoutValidation(MessagingHeaderNames.TraceParent, message.TraceParent.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.TraceState))
        {
            request.Headers.TryAddWithoutValidation(MessagingHeaderNames.TraceState, message.TraceState.Trim());
        }
    }

    private async Task ApplyAuthenticationAsync(
        HttpRequestMessage request,
        byte[] payloadBytes,
        CancellationToken cancellationToken)
    {
        if (_authMode == WebhookAuthMode.HmacSha256
            && !string.IsNullOrEmpty(_hmacSecret))
        {
            var (timestamp, signature) = WebhookHmacSigner.Sign(
                _hmacSecret,
                payloadBytes,
                _timeProvider.GetUtcNow());
            request.Headers.TryAddWithoutValidation(_timestampHeaderName, timestamp);
            request.Headers.TryAddWithoutValidation(_signatureHeaderName, signature);
            return;
        }

        if (_authMode == WebhookAuthMode.EntraClientCredentials
            && _entraClient is not null
            && _entraScopes is not null)
        {
            try
            {
                var tokenResult = await _entraClient
                    .AcquireTokenForClient(_entraScopes)
                    .ExecuteAsync(cancellationToken)
                    .ConfigureAwait(false);
                request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", tokenResult.AccessToken);
            }
            catch (MsalServiceException ex) when (ex.StatusCode is 408 or 429 or >= 500)
            {
                throw new TransientBrokerException(
                    PublisherName,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Microsoft Entra ID token endpoint transient error (HTTP {ex.StatusCode}): {ex.Message}"),
                    ex);
            }
        }
    }
}
