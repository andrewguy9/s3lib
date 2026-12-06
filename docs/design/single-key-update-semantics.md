# Single-key update semantics

Status: draft for discussion (2026-12-06). This document specifies the problem and requirements before selecting public API names or implementation mechanics.

## 1. Motivation

s3lib is a general-purpose platform library, not an application-specific storage abstraction. An application developer should be able to express a state change without asking the library maintainers to add another special-purpose update operation. We want a small, mechanically justified set of operations whose composition covers the useful semantic space.

The original motivation for s3lib was a bucket whose listing was larger than host memory. An implementation that accumulates the entire listing before returning it is not acceptable. Streaming and bounded auxiliary memory are foundational properties, not optional optimizations.

Many s3lib callers also have tight latency budgets. A native conditional request and a client-side sequence of requests can express the same logical effect, but have materially different latency, bandwidth, permissions and conflict behavior. The library must expose that distinction, allowing callers to decide whether the extra capability justifies the cost.

HTTP/1.1 is the inspiration: PUT and DELETE describe effects, while conditional request headers describe when those effects are permitted. See [RFC 2616 §§9.6–9.7, 14.24, 14.26](https://www.rfc-editor.org/rfc/rfc2616.html), [RFC 7232](https://www.rfc-editor.org/rfc/rfc7232.html) and [RFC 9110 §§8.8, 9.3.4–9.3.5, 13](https://www.rfc-editor.org/rfc/rfc9110.html). We borrow this separation, not the assumption that every HTTP precondition is implemented by S3 or that HTTP defines all possible state transformations.

## 2. Requirements

All of the following are mandatory (AND, not a priority ordering).

1. **Semantic completeness.** Cover the defined space of useful single-key state changes. Derive the interface from the semantics rather than accumulating application-specific convenience methods. Acceptance: a developer should not need a new library feature merely to express another combination of the defined effects and conditions.
2. **Fixed auxiliary memory.** Library overhead is O(1) in object size and number of keys for streaming operations, with bounded buffers and a bounded number of in-flight requests. Caller-provided values and transformation state are not counted as library overhead, but the library must not silently materialize them. A non-streamable caller transformation cannot be promised constant total memory.
3. **Composability.** Effects, conditions and observations should combine without duplicating application logic. The primitives must remain useful independently of composite helpers. Do not introduce a separate public method for every table row unless justified.
4. **Network efficiency and transparency.** Use native conditional requests when available. Do not introduce a preliminary HEAD or GET to implement a native condition. A primitive is one logical S3 operation and, for a single-request payload, one application-level HTTP request on the normal path. Document multipart requests, retries, additional round trips, transferred bytes and permissions separately. Do not hide a multi-request algorithm behind an apparently single-request primitive.
5. **Concurrency correctness.** A successful mutation must satisfy its condition at its atomic commit point. A failed condition must not perform the requested mutation. An operation with no mutation may linearize at an authoritative observation. Correctness must not depend on other clients using s3lib or cooperating with a client-side lock. Distinguish contention, rejected conditions, transport failures and unknown commit outcomes; do not silently weaken the caller's condition.
6. **Generality.** Do not embed application-specific schemas, equality rules, merge policies or assumptions about the data. Define the operation before naming it.

## 3. Scope and state model

Consider the current logical state of one key in an ordinary S3 general-purpose bucket. The state is either absent (bottom) or present with an object body and an S3 ETag. An empty object is present. A current delete marker is logically absent; older versions and creation of delete markers are not part of the abstract state. This is not a transaction across keys, a version-history API or a guarantee about metadata-only changes.

For a fixed caller-supplied ETag e, partition the state universe U into three disjoint sets:

- A: absent.
- M(e): present with ETag equal to e.
- D(e): present with ETag different from e.

P = M(e) union D(e) is the set of present states. U = A union P. ETag is an opaque validator, not a unique revision number, universal content hash or proof that no intervening write occurred. In particular, same-ETag replacements and metadata-only modifications are not necessarily detected. If stronger revision identity is needed, it is a separate requirement and must not be claimed by this API.

### Effects

- **Set:** store a caller-supplied value. This is independent of the current value.
- **Delete:** make the logical key absent.
- **Derive:** compute the new value from the observed current value (including absence if the transformation is defined for it). A successful write must be based on the state it is replacing, within the stated validator model.

The distinction between set and derive is operationally important even though set is mathematically a constant transformation. Delete is a transition to absence, not a write of empty bytes. A future general transformation may return a delete or no-change decision as well as a value; its result contract is open.

### Conditions

The initial discussion identified four conditions: any state, absent, present, and matching ETag. It also raised the use case of a value that does not match. To avoid an incomplete algebra, the following truth table includes all subsets of the three state classes for one fixed ETag.

| Condition | A | M(e) | D(e) |
| --- | --- | --- | --- |
| Any state (U) | yes | yes | yes |
| Absent (A) | yes | no | no |
| Present (P) | no | yes | yes |
| ETag matches (M) | no | yes | no |
| Present and ETag differs (D) | no | no | yes |
| Absent or ETag differs (A union D) | yes | no | yes |
| Absent or ETag matches (A union M) | yes | yes | no |
| Never (empty set) | no | no | no |

The last condition is a trivial local rejection, not a useful remote operation. The other seven are all the nonempty predicates expressible over this partition. This is a bounded universe for the stated model, not a claim to cover arbitrary byte predicates, multiple validators, timestamps, metadata or every HTTP extension. The additional three nontrivial conditions are proposed for review, rather than previously agreed API surface.

## 4. Coverage matrix

The first twelve rows preserve the original discussion. The remaining nine close the predicate algebra above. A dash in the s3lib column means there is no dedicated public operation expressing that complete effect and condition directly; callers can already assemble some composites from existing methods.

| Effect | Required current state | S3 native subset | Current s3lib subset |
| --- | --- | --- | --- |
| Set | Any | PutObject | put_object / put_object2 |
| Set | Absent | PutObject, If-None-Match: * | put_object / put_object2, if_none_match=True |
| Set | Present | No documented presence-only PUT | — |
| Set | ETag matches | PutObject, If-Match: ETag | put_object / put_object2, if_match=etag |
| Delete | Any | DeleteObject | delete_object |
| Delete | Absent | No conditional DELETE for absence | — |
| Delete | Present | DeleteObject, If-Match: * | — |
| Delete | ETag matches | DeleteObject, If-Match: ETag | — |
| Derive | Any | No native transform | — |
| Derive | Absent | No native transform | — |
| Derive | Present | No native transform | — |
| Derive | ETag matches | No native transform | — |
| Set | Present and ETag differs | No | — |
| Set | Absent or ETag differs | No | — |
| Set | Absent or ETag matches | No | — |
| Delete | Present and ETag differs | No | — |
| Delete | Absent or ETag differs | No | — |
| Delete | Absent or ETag matches | No | — |
| Derive | Present and ETag differs | No | — |
| Derive | Absent or ETag differs | No | — |
| Derive | Absent or ETag matches | No | — |

Within this model, the original 12 rows have six documented S3 native mutation forms, four directly exposed by s3lib. The expanded 21 rows have the same six and four; these are counts of semantic combinations, not necessarily public methods. A derive-from-absence can reduce to local computation followed by one create-only PUT; it is not a server-side transform.

Evidence: [current Connection implementation](../../s3lib/__init__.py) (reviewed on master; blob a1f03e03e3dd8f46cbc6ab35ad0ffb9295406d65). The two PUT interfaces accept both create-only and ETag-match conditions. The single-key DELETE interface accepts only bucket and key. The bulk DELETE interface takes keys and batches them, with no documented conditional argument. The HEAD interface currently discards the response status; GET interfaces expose conditional reads. The copy interface accepts a raw headers dictionary; that is not the same as a typed, documented conditional-copy contract.

AWS references: [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html), [PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html), [conditional deletes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html), [DeleteObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html), [conditional reads](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-reads.html).

The matrix concerns destination state for single-key body mutations. Conditional copy, multipart completion, conditional bulk delete, and directory-bucket-only size/time delete conditions merit a separate parity inventory. They are not counted as additional rows here. A wildcard PUT If-Match is not documented as a presence test; do not assume HTTP wildcard semantics are implemented there without a service test.

## 5. Delivery plan

Let L be the set of directly exposed s3lib semantics, S the documented native S3 subset, and T the target semantic universe defined above. Today L is a proper subset of S, which is a proper subset of T.

### Milestone 1: native parity (L = S)

Expose the two missing single-key conditional delete forms: present and matching ETag. Preserve the unconditional delete behavior. Pass the condition through the signed request, with wildcard and literal ETag encoding distinguished. No preliminary observation or emulation is needed. Audit response/status behavior and consistency with the existing PUT interfaces before choosing signatures. Check native conditional bulk delete, copy and multipart support separately rather than silently expanding the scope of this single-key table.

### Milestone 2: semantic completeness (L expanded by composites = T)

Add only the smallest composable basis necessary to cover the remaining semantics. Every composite must preserve the same logical correctness guarantees as a native operation within the state model. It may incur additional requests; callers must knowingly select that cost. Do not claim a single atomic S3 request where there is a client-side algorithm. A successful conditional commit can nevertheless be atomic at the logical-key level.

## 6. Candidate composite construction (not a public API proposal)

A general approach is optimistic concurrency control:

1. Observe the key with HEAD if only existence/ETag is needed, or GET if the body is needed. A confirmed missing key is distinct from permission failure or an unknown result.
2. Evaluate the caller's predicate on the observed state. Reject if false. Compute or obtain the requested new value if necessary.
3. If writing from absence, use a create-only PUT. If writing or deleting a present key, use a conditional mutation with the observed ETag. For a permitted no-op, the authoritative observation can be the linearization point.
4. If the observation is invalidated by contention, report a conflict or repeat from a fresh observation according to an explicit retry policy. Never silently substitute a new caller-supplied expected ETag. Re-evaluate the original predicate and recompute derived output on each retry.

This construction is a candidate proof of coverage, not yet a validated implementation. The compare-and-commit step must use an atomic service-side condition; a HEAD followed by an unconditional PUT or DELETE is not sufficient.

| Example | Normal-path S3 requests | Notes |
| --- | --- | --- |
| Native set/delete with supported condition | 1 | No extra observation |
| Set only if present | HEAD + conditional PUT (2) | Retry or report contention if ETag changed |
| Set if ETag differs | HEAD + conditional PUT (2) | Evaluate inequality, then guard observed ETag or absence |
| Delete only if absent | HEAD (1) | Successful no-op at the observation; no delete marker is created |
| Derive from absence | conditional PUT (1) | Compute from absence locally; no body to fetch |
| Derive from present value | GET + conditional PUT (2) | Read the ETag from the same GET as the body |
| Derive from any state | GET + conditional PUT (2) | Use create-only PUT on confirmed absence |
| Delete if absent or ETag matches | HEAD + conditional DELETE (up to 2) | Absent branch is a no-op; present branch is guarded |

Counts are normal-path logical HTTP operations for single-request payloads, not TCP packet counts, and exclude redirects, authentication setup, multipart and retry traffic. A rejected observation may take fewer requests. Retrying a two-request attempt can repeat both requests and transfer the body again. Contention can prevent progress indefinitely unless a deadline or retry limit is chosen.

For an absent-only delete, the proposed semantics are an assertion of absence with no state change, not a demand to create a version-history delete marker. This is race-safe as a logical-key no-op but is not a promise that the key remains absent after the call returns. Likewise a no-op set when the desired state is already observed can linearize at the observation, provided the equality rule is sound. Whether to expose a separate ensure-value operation (avoid unnecessary transfer/writes) is open; do not silently equate ETag with arbitrary byte equality.

## 7. Acceptance and verification

- Table-driven tests cover every allowed and rejected state/effect combination, including absence, empty objects, equal ETags and unequal ETags.
- Native conditional requests have no preliminary HEAD/GET. Test wildcard vs quoted literal header serialization, signing, success and failed-condition outcomes.
- Deterministic interleavings: two creators, two competing derived writes, a delete between observation and commit, a replacement before a conditional delete, and a recreate after deletion. Verify no stale unguarded mutation is performed.
- Distinguish a rejected caller predicate from a retryable observation conflict, a missing key, access denial, and a lost response with unknown commit status. S3 can report 404, 409 or 412 depending on the operation and race; confirm the mapping with integration tests.
- Test same-ETag/ABA and metadata-only changes to document the limit of the validator model rather than promise revision-level isolation.
- Instrument request counts and transferred bytes on uncontended and conflict paths. Measure bounded memory with increasing object sizes and retry counts; do not retain prior attempts' buffers. Define replayability for input streams and transformation output.
- Document cancellation, retry budgets and ambiguous commits. Do not automatically replay a non-idempotent transform after an unknown commit result or promise exactly-once effects for arbitrary callbacks.
- Preserve existing API behavior where possible; names, return types and error conventions require review.

## 8. Open design questions and deferred work

- Confirm the proposed expanded predicate universe, including the distinction between present-and-different and absent-or-different, before selecting a minimal basis.
- Define the result model (applied, no-op, condition false, conflict, unknown outcome), retry ownership and whether the caller can supply a replayable streaming transformation. A callback may run more than once; external side effects cannot be made atomic with S3 by this algorithm.
- Decide how to express desired-state reconciliation (skip writes when the value is already correct) without assuming a particular hash or serialization. Define equality, whether metadata participates, and how to compare streams without unbounded memory.
- Verify AWS behavior on real S3, including absent keys, versioned buckets, permissions and conflict responses. Do not generalize to S3-compatible providers without checking their guarantees.
- Keep prefix/multi-key rectification separate. It must preserve bounded memory; a candidate is a streaming merge of sorted desired keys and a sorted listing. A sequence of single-key commits is not an atomic multi-key transaction.

No implementation or public API naming is approved by this draft.
