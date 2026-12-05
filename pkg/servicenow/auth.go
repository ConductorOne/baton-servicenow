package servicenow

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/conductorone/baton-sdk/pkg/uhttp"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// oauthEndpointPath is the ServiceNow OAuth token endpoint, relative to the instance.
const oauthEndpointPath = "/oauth_token.do"

// OAuthClientCredentials holds an OAuth 2.0 client-credentials application
// registered in ServiceNow (System OAuth > Application Registry).
type OAuthClientCredentials struct {
	ClientID     string
	ClientSecret string
}

// tokenFetchError marks a failure to obtain an access token. It is distinct
// from a 401 on an API call: retrying the API call would only repeat the same
// failing token request, so withAuthRetry returns it immediately.
type tokenFetchError struct {
	tokenURL string
	err      error
	// code, when not OK, overrides the gRPC status code of err. Rejected
	// credentials (HTTP 400/401/403) are terminal for the SDK retryer.
	code codes.Code
}

func (e *tokenFetchError) Error() string {
	return fmt.Sprintf("baton-servicenow: failed to obtain OAuth access token from %s (check client id, client secret, and that the client credentials grant is enabled): %v", e.tokenURL, e.err)
}

func (e *tokenFetchError) Unwrap() error { return e.err }

// GRPCStatus lets status.Code / status.FromError (as the SDK retryer uses
// them) see the classification. Only Unavailable and DeadlineExceeded are
// retried by the SDK; ServiceNow reports bad credentials as OAuth
// server_error, which the SDK classifier would otherwise map to Unavailable.
func (e *tokenFetchError) GRPCStatus() *status.Status {
	if e.code != codes.OK {
		return status.New(e.code, e.Error())
	}
	if st, ok := status.FromError(e.err); ok {
		return status.New(st.Code(), e.Error())
	}
	return status.New(codes.Unknown, e.Error())
}

// rejectedCredentialCode maps a token endpoint HTTP status that means the
// request itself was refused to a terminal gRPC code.
func rejectedCredentialCode(httpStatus int) codes.Code {
	switch httpStatus {
	case http.StatusBadRequest:
		return codes.InvalidArgument
	case http.StatusUnauthorized:
		return codes.Unauthenticated
	case http.StatusForbidden:
		return codes.PermissionDenied
	default:
		return codes.OK
	}
}

// tokenFetchErrorSource tags every error from the wrapped source as a
// tokenFetchError.
type tokenFetchErrorSource struct {
	tokenURL string
	inner    oauth2.TokenSource
}

func (s *tokenFetchErrorSource) Token() (*oauth2.Token, error) {
	tok, err := s.inner.Token()
	if err != nil {
		tfe := &tokenFetchError{tokenURL: s.tokenURL, err: err}
		var re *oauth2.RetrieveError
		if errors.As(err, &re) && re.Response != nil {
			tfe.code = rejectedCredentialCode(re.Response.StatusCode)
		}
		return nil, tfe
	}
	return tok, nil
}

func isTokenFetchError(err error) bool {
	var tfe *tokenFetchError
	return errors.As(err, &tfe)
}

// tokenURL is the instance's OAuth token endpoint. The token endpoint sits on
// the instance root, not under /api. The base URL override replaces the
// https://DEPLOYMENT.service-now.com/api prefix (see apiURL), so only its
// scheme and host are used here.
func (c *Client) tokenURL() string {
	if c.baseURLOverride {
		// NewClient has already checked the override has a scheme and host.
		if parsed, err := url.Parse(c.baseURL); err == nil {
			return parsed.Scheme + "://" + parsed.Host + oauthEndpointPath
		}
	}
	return "https://" + c.baseURL + oauthEndpointPath
}

// UseOAuthClientCredentials switches the client from Basic auth to OAuth 2.0
// client credentials. base is the uhttp client (logger, TLS settings) that
// carries both the token and the API requests. The static Authorization header
// is no longer set; the token source adds a Bearer header and refreshes it.
//
// The SDK helper uhttp.NewOAuth2ClientCredentials leaves the credential style
// on auto-detect, which first sends them in an HTTP Basic header and only
// falls back to the body after a failure. ServiceNow's /oauth_token.do takes
// client_id and client_secret as form-body parameters, so the clientcredentials
// config is built here with AuthStyleInParams.
func (c *Client) UseOAuthClientCredentials(ctx context.Context, creds OAuthClientCredentials, base *http.Client) error {
	tokenURL := c.tokenURL()
	cfg := &clientcredentials.Config{
		ClientID:     creds.ClientID,
		ClientSecret: creds.ClientSecret,
		TokenURL:     tokenURL,
		AuthStyle:    oauth2.AuthStyleInParams,
	}
	ctx = context.WithValue(ctx, oauth2.HTTPClient, base)
	ts := &tokenFetchErrorSource{tokenURL: tokenURL, inner: uhttp.NewClassifyingTokenSource(cfg.TokenSource(ctx))}
	baseHTTP, err := uhttp.NewBaseHttpClientWithContext(ctx, oauth2.NewClient(ctx, ts))
	if err != nil {
		return fmt.Errorf("baton-servicenow: failed to build OAuth HTTP client: %w", err)
	}
	c.httpClient = baseHTTP
	c.auth = ""
	return nil
}
