package s3client

import "testing"

func TestNamespaceOwnershipID(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, endpoint, region, bucket, prefix, want string
	}{
		{"original", "https://s3.example.com", "us-east-1", "test-bucket", "private", "19bc018a2a2f497e90d546f77756ea3a63f7ad4439377161654bf15974f1cefa"},
		{"trailing prefix slash", "https://s3.example.com", "us-east-1", "test-bucket", "private/", "19bc018a2a2f497e90d546f77756ea3a63f7ad4439377161654bf15974f1cefa"},
		{"one slash trimmed", "https://s3.example.com", "us-east-1", "test-bucket", "private//", "573ebcd9e43d4fb8d07d63d8c4e9c2f5b348df0bca1d00a97efb9211fa8a6a3a"},
		{"endpoint slash", "https://s3.example.com/", "us-east-1", "test-bucket", "private", "80003c9256dac67225597b73e680f1b2846775ee150e857affeb1419ed57a223"},
		{"endpoint case", "https://S3.example.com", "us-east-1", "test-bucket", "private", "872f009fea2a0e1fbb6954d03027ee72e8bddfa4a6a89089953113256e3ac338"},
		{"default endpoint", "", "us-east-1", "test-bucket", "private", "2b9e9707d4b0c6a002af8636a84d91ff229ceed0b6781436f94f915536b6519b"},
		{"region", "https://s3.example.com", "us-east-2", "test-bucket", "private", "1a7ba74cad26ab45f0a8d9b0e8197e814174993e45ebfaabdf4dc424ac270e00"},
		{"bucket", "https://s3.example.com", "us-east-1", "other-bucket", "private", "689bd8bdec1a009e79e727da73dffe45aa85ceb6aeba5740f230649f330443a3"},
		{"prefix case", "https://s3.example.com", "us-east-1", "test-bucket", "Private", "9171479be109a026e84430fe73f13c17a53287ba9cab4890255dde51bb959e0e"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := NamespaceOwnershipID(tt.endpoint, tt.region, tt.bucket, tt.prefix); got != tt.want {
				t.Fatalf("namespace digest = %s, want %s", got, tt.want)
			}
		})
	}
}

func TestValidEndpoint(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		endpoint string
		want     bool
	}{
		{"https://s3.example.com", true},
		{"https://s3.example.com/", true},
		{"HTTPS://s3.example.com", true},
		{"http://LOCALHOST:9000", true},
		{"http://minio:9000", true},
		{"http://store.INTERNAL", true},
		{"http://store.local", true},
		{"http://127.0.0.1:9000", true},
		{"http://[::1]:9000", true},
		{"http://10.0.0.1", true},
		{"http://172.16.0.1", true},
		{"http://192.168.0.1", true},
		{"http://[fd00::1]", true},
		{"http://s3.example.com", false},
		{"http://store.notlocal", false},
		{"https://s3.example.com/path", false},
		{"https://s3.example.com/?a=b", false},
		{"https://s3.example.com/#fragment", false},
		{"https://user@s3.example.com", false},
		{"ftp://localhost", false},
		{"https://", false},
		{"https://%zz", false},
		{"", false},
	} {
		t.Run(tt.endpoint, func(t *testing.T) {
			t.Parallel()
			if got := ValidEndpoint(tt.endpoint); got != tt.want {
				t.Fatalf("ValidEndpoint(%q) = %t, want %t", tt.endpoint, got, tt.want)
			}
		})
	}
}
