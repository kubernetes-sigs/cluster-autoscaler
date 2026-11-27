# Experimental Cloud Provider Interfaces (`pkg/cloudprovider/experimental`)

> **Stability Warning:** This package is an explicit exception to the [API Stability Policy](../../../CODE_CONVENTIONS.md#api-stability-policy). Interfaces and helpers here carry **no backward-compatibility guarantees** and may change or be removed without deprecation cycles until promoted to `pkg/cloudprovider/v2`.

**Goal:** Provide an unstable sandbox for incrementally iterating toward a next-generation Cloud Provider interface (`pkg/cloudprovider/v2`) without requiring large, all-at-once rewrites or breaking existing `pkg/cloudprovider` consumers.

---

## Why This Package Exists

Designing a complete Cloud Provider V2 upfront in a vacuum risks slow feedback loops, speculative abstractions, and painful all-or-nothing migrations. At the same time, experimenting directly in `pkg/cloudprovider` creates breaking changes for downstream providers and mixes unstable ideas into a stable API.

This package creates a dedicated space to prototype, validate, and refine candidate V2 interfaces in real usage while keeping `pkg/cloudprovider` (see [POLICY.md](../POLICY.md)) stable. The guidelines below are intentionally lightweight and are expected to evolve as we learn from the first experimental interfaces.

---

## Guidelines

```mermaid
flowchart LR
    Core["CA Core (pkg/core, processors)"] --> Exp["pkg/cloudprovider/experimental"]
    Core --> V1["pkg/cloudprovider (V1)"]
    Exp --> V1
    Exp -. "graduates to" .-> V2["pkg/cloudprovider/v2"]
```

- **Prefer small, composable interfaces over a single monolith:** Rather than replacing `CloudProvider` or `NodeGroup` with one large V2 interface, split new functionality into small, focused interfaces. This lets independent areas evolve at their own pace and aligns with Cluster Autoscaler's long-term goal of becoming a reusable autoscaling library, where downstream consumers may only need specific building blocks (such as scale-up alone). In this model, Cloud Provider V2 can be formed as the aggregate of promoted interfaces, and any V1 methods not carried forward are dropped when moving off V1.
- **Keep `pkg/cloudprovider` untouched:** `pkg/cloudprovider/experimental` may import `pkg/cloudprovider` for shared value types (such as `Instance`), while `pkg/cloudprovider` never imports `experimental`.
- **Do not embed V1 interfaces:** Define standalone experimental interfaces without embedding `cloudprovider.NodeGroup` or `cloudprovider.CloudProvider`. Because Go interfaces are satisfied implicitly, existing provider implementations can still satisfy them, mocks stay small, and V2 is not tied to V1's structure.
- **Rely on Go types rather than `ErrNotImplemented`:** Avoid introducing `ErrNotImplemented` semantics in new experimental interfaces; express optional capabilities through Go types instead.
- **Keep V1/V2 branching localized:** Push V1/V2 branching as far in the call stack as practical so core algorithms stay readable. Different changes will naturally need different fallback shapes, so we avoid prescribing a single universal wrapper pattern. Use a helper only when both paths are genuinely uniform to the caller, and branch explicitly when behavioral differences matter.
- **Iterate in place:** Evolve or remove experimental interfaces directly rather than stacking multiple fallback layers.

---

## Graduation to `pkg/cloudprovider/v2`

The formal graduation process and criteria for promoting interfaces from `pkg/cloudprovider/experimental` to `pkg/cloudprovider/v2` are still to be clarified. Before any interface graduates to `v2`, we expect to have a review and feedback period so that all consumers and cloud provider maintainers can share their opinions and validate the design.

---

## Recommended Hygiene

To keep `experimental` organized without slowing down iteration, the following practices are recommended where practical:

- **`kwok` reference implementation (where feasible):** When an interface maps naturally to `kwok`, consider adding a `kwok` implementation so both V1 and experimental paths are exercised in CI. Given `kwok`'s intentional simplicity, some cloud-specific interfaces may be impractical to model there and can rely on unit or downstream tests instead.
- **Registry tracking:** Track experimental interfaces in the table below with an owner, status (e.g., active, graduated, disqualified), and brief notes so reviewers and contributors have visibility into both ongoing experiments and past decisions.

---

## Experimental Interfaces

| Interface | Owner | Status | Notes |
|---|---|---|---|
| *(none yet)* | - | - | - |
