# PostHog feature flag evaluator

The flag matcher ports classic release condition ordering, first-matching
condition behavior, payload selection, and variant bucketing from PostHog's
Rust flag service. It also uses the PostHog Go SDK's SHA-1 bucketing calculation
and adapts its property matching and JSON number formatting.

- PostHog Rust service, [d5af6706d3a55ec5c06df8aadf4f2376972753a0](https://github.com/PostHog/posthog/tree/d5af6706d3a55ec5c06df8aadf4f2376972753a0/rust/feature-flags/src).
  The relevant files are `flags/flag_matching.rs`, `flags/v1_bucketing.rs`,
  and `properties/property_matching.rs`. [License](LICENSE.posthog).
- PostHog Go SDK, [109b91454bb0664d1051c85acfbdfc5828b7335b](https://github.com/PostHog/posthog-go/blob/109b91454bb0664d1051c85acfbdfc5828b7335b/featureflags.go).
  [License](LICENSE.posthog-go).

This evaluator uses distinct-ID bucketing and the supplied person properties.
The supported filter operators are listed in `validate.go`.
