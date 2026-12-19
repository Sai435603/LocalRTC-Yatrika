package authentication

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGenerateAndHashCredential(t *testing.T) {
	plain, prefix, hash, err := GenerateCredential("ytkdev")
	require.NoError(t, err)
	require.NotEmpty(t, plain)
	require.NotEqual(t, plain, hash)
	require.True(t, len(prefix) > 6)
	require.True(t, ConstantTimeEqual(hash, HashSecret(plain)))
	require.False(t, ConstantTimeEqual(hash, HashSecret("wrong-key")))
}

func TestExtractHeaders(t *testing.T) {
	require.Equal(t, "abc", ExtractDeviceKey("abc", "Device xyz"))
	require.Equal(t, "xyz", ExtractDeviceKey("", "Device xyz"))
	require.Equal(t, "adm", ExtractAdminKey("", "Bearer adm"))
	require.Equal(t, "hdr", ExtractAdminKey("hdr", "Bearer adm"))
}
