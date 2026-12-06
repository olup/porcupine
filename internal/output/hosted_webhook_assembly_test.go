package output

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/delivery"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestWebhookAssemblyArtifactLimit(t *testing.T) {
	t.Parallel()
	const overhead int64 = 512 << 10
	inputs := []PipelineAssemblyInput{
		{
			Fragment: PipelineFragment{Members: []PipelineMember{{Bytes: 100}, {Bytes: 500}, {Bytes: 200}}},
			Eligible: []int{0, 2},
		},
		{
			Fragment: PipelineFragment{Members: []PipelineMember{{Bytes: 400}}},
			Eligible: []int{0},
		},
		{
			Fragment: PipelineFragment{Members: []PipelineMember{{Bytes: 1000}}},
		},
	}
	if got := WebhookAssemblyArtifactLimit(nil); got != overhead {
		t.Fatalf("empty reservation = %d, want %d", got, overhead)
	}
	if got, want := WebhookAssemblyArtifactLimit(inputs), overhead+700+3*1024; got != want {
		t.Fatalf("eligible reservation = %d, want %d", got, want)
	}
	inputs[0].Fragment.Members[0].Bytes = lakeapi.MaxImmutableEffectObjectBytes
	if got, want := WebhookAssemblyArtifactLimit(inputs), overhead+lakeapi.MaxImmutableEffectObjectBytes; got != want {
		t.Fatalf("capped reservation = %d, want %d", got, want)
	}
}

func TestHostedWebhookAssemblyMemberDecodeBound(t *testing.T) {
	t.Parallel()
	input := strings.NewReader(`[{},` + strings.Repeat(`0,`, 1<<20) + `0]`)
	if _, err := decodeHostedAssemblyMembers(input, 1); err == nil || err.Error() != "webhook fragment event count mismatch" {
		t.Fatalf("surplus members: %v", err)
	}
	if read := input.Size() - int64(input.Len()); read > 1024 {
		t.Fatalf("read %d bytes before rejecting surplus members", read)
	}
	for _, raw := range []string{`[]`, `[{},{}]`, `{}`, `[{}] {}`, `[{}] [`, `[{}]`, `[{} `} {
		wantValid := raw == `[{}]`
		members, err := decodeHostedAssemblyMembers(strings.NewReader(raw), 1)
		if (err == nil) != wantValid || wantValid && len(members) != 1 {
			t.Fatalf("decode %q: members=%d error=%v", raw, len(members), err)
		}
	}
	for _, count := range []int{0, -1, delivery.WebhookChunkEvents + 1} {
		if _, err := decodeHostedAssemblyMembers(strings.NewReader(`[{}]`), count); err == nil {
			t.Fatalf("accepted count %d", count)
		}
	}
}

func assemblyTestClaim(t *testing.T) frozenWebhookAssemblyClaim {
	t.Helper()
	key := lakeapi.ProjectWriteKey{SourceID: eventapi.NewID(), ProjectID: "project"}
	scope := lakeapi.HostedProjectScope{Key: key, CatalogID: lakeapi.SharedNativeCatalogID(key.SourceID, key.ProjectID), StreamID: eventapi.NewID()}
	target := FrozenWebhookTarget{PipelineID: "pipeline", PipelineIncarnation: "pipeline-v1", RuleRevision: "rule-v1", DestinationRevision: "destination-v1", Rule: delivery.WebhookRule{DeliveryMode: "batch", IntervalSeconds: 60}}
	fragment := immutableWebhookFragment{FragmentID: "fragment", Target: target, EventUUIDs: []string{"a", "b"}, EventBytes: []int64{2, 2}, Body: lakeapi.ImmutableObjectRef{Key: "key", SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Bytes: 7}, WindowStartMS: 0, WindowEndMS: 60000}
	claim := frozenWebhookAssemblyClaim{Scope: scope, TenantID: "tenant", Target: target, WindowStartMS: 0, WindowEndMS: 60000, Generation: "generation-v1", AttemptID: eventapi.NewID(), Fragments: []hostedAssemblyFragment{{Position: hostedFragmentPosition{scope, 1, fragment.FragmentID, 0}, Fragment: fragment, Members: []int{0, 1}}}, MaxFragments: hostedAssemblyMaxFragments, MaxReadBytes: hostedAssemblyMaxReadBytes, MaxBodyBytes: lakeapi.MaxImmutableEffectObjectBytes}
	freezeAssemblyTestClaim(t, &claim)
	return claim
}

func freezeAssemblyTestClaim(t *testing.T, claim *frozenWebhookAssemblyClaim) {
	t.Helper()
	fingerprint, err := hostedAssemblyFingerprint(claim.Fragments)
	if err != nil {
		t.Fatal(err)
	}
	claim.MembershipFingerprint = fingerprint
}

func cloneAssemblyTestClaim(t *testing.T, claim frozenWebhookAssemblyClaim) frozenWebhookAssemblyClaim {
	t.Helper()
	raw, err := json.Marshal(claim)
	if err != nil {
		t.Fatal(err)
	}
	var copy frozenWebhookAssemblyClaim
	if err := json.Unmarshal(raw, &copy); err != nil {
		t.Fatal(err)
	}
	return copy
}

func TestHostedWebhookAssemblyClaimBounds(t *testing.T) {
	t.Parallel()
	claim := assemblyTestClaim(t)
	if err := validateHostedAssemblyClaim(claim); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*frozenWebhookAssemblyClaim)
	}{
		{"destination", func(c *frozenWebhookAssemblyClaim) { c.Target.DestinationRevision = "destination-v2" }},
		{"pipeline incarnation", func(c *frozenWebhookAssemblyClaim) { c.Target.PipelineIncarnation = "pipeline-v2" }},
		{"stream", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Position.Scope.StreamID = eventapi.NewID() }},
		{"source", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Position.Scope.Key.SourceID = eventapi.NewID() }},
		{"catalog", func(c *frozenWebhookAssemblyClaim) { c.Scope.CatalogID = "other" }},
		{"window", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Fragment.WindowEndMS++ }},
		{"cursor negative", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Position.NextMember = -1 }},
		{"cursor past fragment", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Position.NextMember = 2 }},
		{"cursor skipped backwards", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Position.NextMember = 1 }},
		{"member duplicate", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Members = []int{0, 0} }},
		{"member unordered", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Members = []int{1, 0} }},
		{"member past fragment", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Members = []int{2} }},
		{"member bytes", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Fragment.EventBytes[0]++ }},
		{"zero sequence", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Position.CommitSequence = 0 }},
		{"fragment identity", func(c *frozenWebhookAssemblyClaim) { c.Fragments[0].Position.FragmentID = "other" }},
		{"fragment budget", func(c *frozenWebhookAssemblyClaim) { c.MaxFragments = hostedAssemblyMaxFragments + 1 }},
		{"read budget", func(c *frozenWebhookAssemblyClaim) { c.MaxReadBytes = 6 }},
		{"body budget", func(c *frozenWebhookAssemblyClaim) { c.MaxBodyBytes = lakeapi.MaxImmutableEffectObjectBytes + 1 }},
		{"unbounded window", func(c *frozenWebhookAssemblyClaim) { c.WindowEndMS = 1 << 62 }},
		{"missing generation", func(c *frozenWebhookAssemblyClaim) { c.Generation = "" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			copy := cloneAssemblyTestClaim(t, claim)
			test.mutate(&copy)
			freezeAssemblyTestClaim(t, &copy)
			if err := validateHostedAssemblyClaim(copy); err == nil {
				t.Fatal("invalid frozen claim accepted")
			}
		})
	}
	changed := cloneAssemblyTestClaim(t, claim)
	changed.Fragments[0].Members = []int{1}
	if err := validateHostedAssemblyClaim(changed); err == nil {
		t.Fatal("changed membership accepted under old fingerprint")
	}
}

func TestHostedWebhookAssemblyWireFormat(t *testing.T) {
	t.Parallel()
	// Hashes of the JSON emitted by the service before moving artifact staging.
	scope := lakeapi.HostedProjectScope{Key: lakeapi.ProjectWriteKey{SourceID: "source", ProjectID: "project"}, CatalogID: "catalog", StreamID: "stream"}
	target := FrozenWebhookTarget{PipelineID: "pipeline", PipelineIncarnation: "pipeline-v1", RuleRevision: "rule-v1", DestinationRevision: "destination-v1", Rule: delivery.WebhookRule{DeliveryMode: "batch", IntervalSeconds: 60}}
	ref := lakeapi.ImmutableObjectRef{Key: "fragment.json", VersionID: "fragment-v1", SHA256: "fragment-sha", Bytes: 7}
	position := hostedFragmentPosition{scope, 1, "fragment", 0}
	fragment := immutableWebhookFragment{FragmentID: position.FragmentID, Target: target, EventUUIDs: []string{"a", "b"}, EventBytes: []int64{2, 2}, Body: ref, WindowEndMS: 60000}
	claim := frozenWebhookAssemblyClaim{Scope: scope, Target: target, TenantID: "tenant", Generation: "generation", WindowEndMS: 60000,
		Fragments: []hostedAssemblyFragment{{position, fragment, []int{1}}}}
	freezeAssemblyTestClaim(t, &claim)
	if want := "b392a14b0b869f6fb2b4393ae93a4e40c84baaea961e8e3a10be5475ffb2b664"; claim.MembershipFingerprint != want {
		t.Fatalf("membership fingerprint = %s, want %s", claim.MembershipFingerprint, want)
	}
	position.NextMember = 1
	members := []hostedAssemblyMember{{position, "b", 2, ref}}
	id, err := hostedAssemblyDeliveryID(claim, members)
	if want := "pc_hook_b72311f982cb074699b407d8b94075b0f752043feccdc4f7537c0c4fdf2ced6b"; err != nil || id != want {
		t.Fatalf("delivery ID = %q, want %q, error: %v", id, want, err)
	}
	position.NextMember = 2
	body := lakeapi.ImmutableObjectRef{Key: "delivery.json", VersionID: "delivery-v1", SHA256: "delivery-sha", Bytes: 8}
	manifest := immutableWebhookAssemblyManifest{1, scope, "tenant", target, 0, 60000, "generation", claim.MembershipFingerprint, id, members, body, []hostedFragmentPosition{position}}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := sha256Hex(raw), "d0a3dffee4cbeecec4b0eab673c7718617452a9a02553aad05aa28718e0b7aa2"; got != want {
		t.Fatalf("manifest SHA-256 = %s, want %s", got, want)
	}
}

func TestHostedWebhookAssemblyRejectsOversizedSingletonBeforeRead(t *testing.T) {
	t.Parallel()
	claim := assemblyTestClaim(t)
	in := &claim.Fragments[0]
	in.Members = []int{0}
	in.Fragment.EventUUIDs = []string{"a"}
	in.Fragment.EventBytes = []int64{lakeapi.MaxImmutableEffectObjectBytes - 2}
	in.Fragment.Body.Bytes = lakeapi.MaxImmutableEffectObjectBytes
	freezeAssemblyTestClaim(t, &claim)
	result, err := assembleHostedWebhook(t.Context(), &lakeapi.DuckLakeObjectStore{}, claim)
	if result != (PipelineAssemblyResult{}) || err == nil || err.Error() != "webhook singleton exceeds body limit" {
		t.Fatalf("result = %+v, error = %v", result, err)
	}
}
