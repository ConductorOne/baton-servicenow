package servicenow

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/conductorone/baton-sdk/pkg/uhttp"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestOAuthClientCredentialsFlow(t *testing.T) {
	var tokenCalls int32
	var apiAuth, tokenAuthHeader string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth_token.do":
			atomic.AddInt32(&tokenCalls, 1)
			require.Equal(t, http.MethodPost, r.Method)
			require.NoError(t, r.ParseForm())
			require.Equal(t, "client_credentials", r.PostForm.Get("grant_type"))
			require.Equal(t, "my-id", r.PostForm.Get("client_id"))
			require.Equal(t, "my-secret", r.PostForm.Get("client_secret"))
			tokenAuthHeader = r.Header.Get("Authorization")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"tok123","token_type":"Bearer","expires_in":1799}`))
		case "/api/now/table/sys_user":
			apiAuth = r.Header.Get("Authorization")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"result":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client, err := NewClient(uhttp.NewBaseHttpClient(server.Client()), "", "dev0", nil, nil, nil, server.URL+"/api")
	require.NoError(t, err)
	// base URL override is used as the API prefix; token URL must sit on the instance root.
	client.baseURL = server.URL
	require.NoError(t, client.UseOAuthClientCredentials(context.Background(), OAuthClientCredentials{ClientID: "my-id", ClientSecret: "my-secret"}, server.Client()))

	var resp ListResponse[User]
	_, _, err = client.doRequest(context.Background(), server.URL+"/api/now/table/sys_user", http.MethodGet, nil, &resp)
	require.NoError(t, err)
	_, _, err = client.doRequest(context.Background(), server.URL+"/api/now/table/sys_user", http.MethodGet, nil, &resp)
	require.NoError(t, err)

	require.Equal(t, "Bearer tok123", apiAuth)
	require.Empty(t, tokenAuthHeader, "credentials must be in the body, not an Authorization header")
	require.EqualValues(t, 1, atomic.LoadInt32(&tokenCalls), "token should be cached")
}

func TestOAuthTokenFailureIsNotRetried(t *testing.T) {
	var tokenCalls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oauth_token.do" {
			atomic.AddInt32(&tokenCalls, 1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"server_error","error_description":"access_denied"}`))
			return
		}
		t.Errorf("API call should not be made: %s", r.URL.Path)
	}))
	defer server.Close()

	client, err := NewClient(uhttp.NewBaseHttpClient(server.Client()), "", "dev0", nil, nil, nil, server.URL)
	require.NoError(t, err)
	require.NoError(t, client.UseOAuthClientCredentials(context.Background(), OAuthClientCredentials{ClientID: "a", ClientSecret: "b"}, server.Client()))

	var resp ListResponse[User]
	_, _, err = client.doRequestWithRetry(context.Background(), server.URL+"/now/table/sys_user", http.MethodGet, nil, &resp)
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to obtain OAuth access token")
	require.EqualValues(t, 1, atomic.LoadInt32(&tokenCalls))
}

func TestBasicAuthHeaderUnchanged(t *testing.T) {
	var got string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"result":[]}`))
	}))
	defer server.Close()

	client, err := NewClient(uhttp.NewBaseHttpClient(server.Client()), "Basic dGVzdDp0ZXN0", "dev0", nil, nil, nil, server.URL)
	require.NoError(t, err)
	var resp ListResponse[User]
	_, _, err = client.doRequest(context.Background(), server.URL+"/x", http.MethodGet, nil, &resp)
	require.NoError(t, err)
	require.Equal(t, "Basic dGVzdDp0ZXN0", got)
}

// tokenFailureCode runs one API call against a token endpoint that always
// answers with the given status and body, and returns the token call count and the resulting error.
func tokenFailureCode(t *testing.T, httpStatus int, body string) (int32, error) {
	t.Helper()
	var tokenCalls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&tokenCalls, 1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(httpStatus)
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()

	client, err := NewClient(uhttp.NewBaseHttpClient(server.Client()), "", "dev0", nil, nil, nil, server.URL)
	require.NoError(t, err)
	require.NoError(t, client.UseOAuthClientCredentials(context.Background(), OAuthClientCredentials{ClientID: "a", ClientSecret: "b"}, server.Client()))
	var resp ListResponse[User]
	_, _, err = client.doRequestWithRetry(context.Background(), server.URL+"/now/table/sys_user", http.MethodGet, nil, &resp)
	require.Error(t, err)
	return atomic.LoadInt32(&tokenCalls), err
}

// The SDK retryer retries only Unavailable and DeadlineExceeded.
func retryableByRetryer(err error) bool {
	c := status.Code(err)
	return c == codes.Unavailable || c == codes.DeadlineExceeded
}

func TestOAuthRejectedCredentialsAreTerminal(t *testing.T) {
	for _, hs := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden} {
		calls, err := tokenFailureCode(t, hs, `{"error":"server_error","error_description":"access_denied"}`)
		require.Truef(t, isTokenFetchError(err), "status %d", hs)
		require.Falsef(t, retryableByRetryer(err), "status %d got code %v", hs, status.Code(err))
		require.NotEqual(t, codes.Unknown, status.Code(err))
		require.Contains(t, err.Error(), "failed to obtain OAuth access token")
		require.EqualValues(t, 1, calls)
	}
}

func TestOAuthTransientTokenFailureStaysRetryable(t *testing.T) {
	for _, hs := range []int{http.StatusServiceUnavailable, http.StatusTooManyRequests} {
		_, err := tokenFailureCode(t, hs, `{"error":"temporarily_unavailable"}`)
		require.True(t, isTokenFetchError(err))
		require.Truef(t, retryableByRetryer(err), "status %d got code %v", hs, status.Code(err))
	}
}
