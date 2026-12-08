# Single-key update semantics

Status: draft for discussion; architecture direction agreed 2026-12-08. This document specifies the semantics, resource requirements and internal/public layering before selecting exact signatures or implementation mechanics.

## 1. Motivation

s3lib is a general-purpose platform library, not an application-specific storage abstraction. An application developer should be able to express a state change without asking the library maintainers to add another special-purpose update operation. We want a small, mechanically justified set of operations whose composition covers the useful semantic space.

The original motivation for s3lib was a bucket whose listing was larger than host memory. An implementation that accumulates the entire listing before returning it is not acceptable. Streaming and bounded auxiliary memory are foundational properties, not optional optimizations.

Many s3lib callers also have tight latency budgets. A native conditional request and a client-side sequence of requests can express the same logical effect, but have materially different latency, bandwidth, permissions and conflict behavior. The library must expose that distinction, allowing callers to decide whether the extra capability justifies the cost. Connection reuse is a foundational performance property: TCP/TLS negotiation with S3 is particularly expensive for West Coast clients talking to distant endpoints. A sequence of requests should normally use the same established connection, rather than paying for a new connection on each request.

The architectural opportunity is to make the existing private I/O layer a universal foundation for state computations, rather than implementing response handling, transport policy and connection hygiene independently for each public verb. Existing public contracts remain stable; new numbered public interfaces can expose richer semantics without breaking existing applications.

HTTP/1.1 is the inspiration: PUT and DELETE describe effects, while conditional request headers describe when those effects are permitted. See [RFC 2616 §§9.6–9.7, 14.24, 14.26](https://www.rfc-editor.org/rfc/rfc2616.html), [RFC 7232](https://www.rfc-editor.org/rfc/rfc7232.html) and [RFC 9110 §§8.8, 9.3.4–9.3.5, 13](https://www.rfc-editor.org/rfc/rfc9110.html). We borrow this separation, not the assumption that every HTTP precondition is implemented by S3 or that HTTP defines all possible state transformations.

## 2. Requirements

All of the following are mandatory (AND, not a priority ordering).

1. **Semantic completeness.** Cover the defined space of useful single-key state changes. Derive the interface from the semantics rather than accumulating application-specific convenience methods. Acceptance: a developer should not need a new library feature merely to express another combination of the defined effects and conditions.
2. **Fixed auxiliary memory.** Library overhead is O(1) in object size and number of keys for streaming operations, with bounded buffers and a bounded number of in-flight requests. Caller-provided values and transformation state are not counted as library overhead, but the library must not silently materialize them. A non-streamable caller transformation cannot be promised constant total memory.
3. **Composability.** Effects, conditions and observations should combine without duplicating application logic. The primitives must remain useful independently of composite helpers. Do not introduce a separate public method for every table row unless justified.
4. **Network efficiency and transparency.** Use native conditional requests when available. Do not introduce a preliminary HEAD or GET to implement a native condition. A primitive is one logical S3 operation and, for a single-request payload, one application-level HTTP request on the normal path. Every public operation must document a resource cost contract: peak auxiliary memory, local compute complexity, total and sequential S3 requests (round trips), bytes transferred in each direction, and connection lifetime/reuse. State the successful, rejected, no-op and retry paths separately, including assumptions about streams, multipart requests and permissions. Do not hide a multi-request algorithm behind an apparently single-request primitive.
5. **Concurrency correctness.** A successful mutation must satisfy its condition at its atomic commit point. A failed condition must not perform the requested mutation. An operation with no mutation may linearize at an authoritative observation. Correctness is defined over the native ETag state model in section 3; it must not depend on other clients using s3lib or cooperating with a client-side lock. Distinguish contention, rejected conditions, transport failures and unknown commit outcomes; do not silently weaken the caller's condition.
6. **Generality.** Do not embed application-specific schemas, equality rules, merge policies or assumptions about the data. Define the operation before naming it.
7. **Connection reuse.** Reuse an existing healthy connection wherever possible, including across requests within a composite and across successive operations. Do not introduce extra TCP/TLS handshakes, nested connection leases, or outstanding responses unnecessarily. A completed response must leave its connection ready for reuse; an abandoned or failed stream must release its resources promptly, closing an unsafe connection rather than silently draining an arbitrarily large body. Preserve existing stream and pool ownership conventions.
8. **Simplicity and inspectability.** Keep the implementation small and explicit enough that its memory, compute, request, transit, connection-lifetime and concurrency properties can be established by reading the code. Prefer straightforward composition of existing primitives and existing diagnostics. Formal verification, exhaustive concurrency harnesses and new instrumentation are not prerequisites for this phase.
9. **Public backward compatibility.** Preserve existing public function signatures, return shapes, exceptions and observable behavior. Private underscore-prefixed functions are internal contracts and may be refactored together. When a richer public contract is needed, follow the existing numbered-function convention (for example put_object3 alongside put_object and put_object2), rather than changing an existing contract. Any existing correctness defect that cannot be fixed compatibly must be called out explicitly; do not silently change legacy behavior.

## 3. Scope and state model

Consider the current logical state of one key in an ordinary S3 general-purpose bucket. The state is either absent (bottom) or present with an object body and an S3 ETag. An empty object is present. A current delete marker is logically absent; older versions and creation of delete markers are not part of the abstract state. This is not a transaction across keys, a version-history API or a guarantee about metadata-only changes.

For a fixed caller-supplied ETag e, partition the state universe U into three disjoint sets:

- A: absent.
- M(e): present with ETag equal to e.
- D(e): present with ETag different from e.

P = M(e) union D(e) is the set of present states. U = A union P.

### Content fingerprint: use the native S3 ETag

**Design decision (2026-12-06): the S3 ETag is the authoritative content fingerprint for this design.** S3 intends the ETag to reflect object content, rather than metadata or the history of writes. All matching and nonmatching predicates in this document refer to equality of S3 ETags. Native S3 conditional requests enforce that equality at commit time. Treat the returned ETag string as opaque when transporting it to S3; do not confuse this API treatment with the purpose of the ETag as a content fingerprint.

The common single-part plaintext or SSE-S3 case uses MD5 of the object body. MD5 is not collision-resistant against adversarial input. Multipart upload and other encryption modes can produce ETags that are not the MD5 of the complete body, and identical bytes need not always have identical ETags across upload configurations. Metadata-only changes and repeated writes with the same ETag are intentionally outside the distinction made by this state model. An ETag is not a unique write/revision identifier.

These limitations are accepted, not defects for s3lib to repair. The goal is to expose and compose the native S3 state-exchange semantics, not to create a stronger identity scheme. Do not introduce additional content hashing, full-body comparisons, custom fingerprint metadata, version counters, sidecar objects, or extra network requests to strengthen ETag equality. In particular, do not download an object solely to compute a replacement fingerprint. This is a deliberate non-goal; do not reopen it merely because MD5 is weak or ETags are not canonical across upload methods.

### Optional cryptographic integrity is orthogonal

Applications that need stronger content-integrity verification can use S3's native checksum facilities (for example SHA-256). A checksum verifies object data against an expected digest; it is distinct from the conditional mutation predicate. S3's documented PutObject interface exposes checksum algorithm/value headers independently of If-Match, which compares the current object's ETag. There is no documented way to choose SHA-256 as the ETag algorithm or substitute a stored SHA-256 checksum for the ETag in If-Match. Supplying a SHA-256 checksum for an upload does not change the ETag comparison. Reading a stronger checksum before a conditional mutation does not make the subsequent ETag-guarded mutation a cryptographic compare-and-swap.

Continue to support native checksums as an independent facility; do not make them a prerequisite for the update API. If S3 later exposes a native cryptographic conditional-write predicate, it can be considered under the native-parity principle. Applications requiring cryptographic identity or adversarially collision-resistant atomic comparison today must not assume that the ETag-based API supplies that guarantee.

References: [S3 Object / ETag](https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html), [object integrity and ETag calculation](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html), [PutObject checksum and If-Match headers](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html), [conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).

### State monad: state and observable result

The previous predicate-only model was incomplete: it specified when a mutation is allowed, but not what the caller learns. Model an operation with result type R as a state computation:

    Operation<R> = S -> (R, S)

The input state is the current logical key state; the output is a pair of observable result and resulting state. For example, an unconditional delete and a delete conditioned on presence can both leave the key absent, but only the latter can report whether an object was present at its decision point.

The full native observable result is the HTTP response: R_http = (status, headers, body), with the body represented as a stream where appropriate. The status is only one component of the result. A public API can project this result into a smaller typed value or exception, but a complete native interface must retain access to the original information without another S3 request.

Two operations are semantically equivalent if, for every input state, their resulting states and meaningful observable results are equivalent. HTTP status, S3 error code, relevant headers (such as the new ETag), and returned data may carry information. Request IDs, timing and resource costs are separate diagnostics, not equality of semantic results. An adapter may translate a status into a typed result or exception, but must not erase distinctions required by the contract.

State computations compose by passing the resulting state to the next computation and making the first result available to select that computation (the state monad's bind). This is a specification model, not a proposal to implement a monad framework in Python. A sequence of remote requests is not automatically atomic: other clients can interleave. The composite must use an atomic conditional commit or a valid observation as its linearization point. An outcome describes that point, not a guarantee that the state remains unchanged after return.

The deterministic tables below describe normal, authorized, uncontended execution. Real S3 also has conflict, permission, transport and ambiguous-commit outcomes; those are not ordinary predicate failures. The extended result model is discussed below.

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

The last condition is a trivial local rejection, not a useful remote operation. The other seven are all the nonempty predicates expressible over this partition. This is a bounded universe for the stated model, not a claim to cover arbitrary byte predicates, multiple validators, timestamps, metadata or every HTTP extension. The seven nontrivial conditions are the agreed semantic domain for this design (reviewed 2026-12-06). The public API surface that covers them remains to be selected.

### Complete abstract transition table

Each cell is (result, resulting state). A denotes absence; M and D denote the original present state with matching and different ETag respectively. W is the supplied new value; F(A), F(M), F(D) denote the caller's transformation of the actual input state, not just its class. A successful set/derive may write identical content. Results here are proposed logical categories, not invented HTTP codes.

- OK: requested effect accepted.
- NO: predicate rejected, with no mutation by this operation.
- CHECK: successful absence assertion; no mutation. It is a successful logical delete of an already absent key, distinguished here to make the degenerate path visible. Whether to expose CHECK separately from OK depends on the information actually available and the selected result contract.

| Effect | Predicate | A | M | D |
| --- | --- | --- | --- | --- |
| Set | Any | OK, W | OK, W | OK, W |
| Set | Absent | OK, W | NO, M | NO, D |
| Set | Present | NO, A | OK, W | OK, W |
| Set | Matches | NO, A | OK, W | NO, D |
| Set | Present and differs | NO, A | NO, M | OK, W |
| Set | Absent or differs | OK, W | NO, M | OK, W |
| Set | Absent or matches | OK, W | OK, W | NO, D |
| Delete | Any | OK, A | OK, A | OK, A |
| Delete | Absent | CHECK, A | NO, M | NO, D |
| Delete | Present | NO, A | OK, A | OK, A |
| Delete | Matches | NO, A | OK, A | NO, D |
| Delete | Present and differs | NO, A | NO, M | OK, A |
| Delete | Absent or differs | CHECK, A | NO, M | OK, A |
| Delete | Absent or matches | CHECK, A | OK, A | NO, D |
| Derive | Any | OK, F(A) | OK, F(M) | OK, F(D) |
| Derive | Absent | OK, F(A) | NO, M | NO, D |
| Derive | Present | NO, A | OK, F(M) | OK, F(D) |
| Derive | Matches | NO, A | OK, F(M) | NO, D |
| Derive | Present and differs | NO, A | NO, M | OK, F(D) |
| Derive | Absent or differs | OK, F(A) | NO, M | OK, F(D) |
| Derive | Absent or matches | OK, F(A) | OK, F(M) | NO, D |

This table is a minimum result specification. NO is intentionally refined where native S3 results distinguish missing from mismatch, as in the next table. Do not infer that every abstract result is obtainable from every native request.

Delete-only-if-absent is degenerate: it never changes state and reduces to an absence assertion (HEAD), not a new mutation verb. Unconditional delete and delete-only-if-present have the same logical final state in every normal case but different observable results. Conditional delete is useful precisely because the response can distinguish whether an object was removed. Completeness means covering observable semantics, not introducing a method for every row.

## 4. Coverage matrix

The first twelve rows preserve the original discussion. The remaining nine close the predicate algebra above. A dash in the s3lib column means there is no dedicated public operation expressing that complete effect and condition directly; callers can already assemble some composites from existing methods.

| Effect | Required current state | S3 native subset | Current s3lib subset |
| --- | --- | --- | --- |
| Set | Any | PutObject | put_object / put_object2 |
| Set | Absent | PutObject, If-None-Match: * | put_object / put_object2, if_none_match=True |
| Set | Present | No; If-Match: * returns 501 in live probe | — |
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

The matrix concerns destination state for single-key body mutations. Conditional copy, multipart completion, conditional bulk delete, and directory-bucket-only size/time delete conditions merit a separate parity inventory. They are not counted as additional rows here. **Experiment result (2026-12-07, maintainer, real S3):** a PUT with the literal unquoted `If-Match: *` returns HTTP 501 Not Implemented for both existing and absent keys. S3 does not implement this HTTP/1.1 wildcard presence predicate for PUT in the tested configuration. Replace-only remains a composite (HEAD + ETag-conditional PUT); do not attempt to use the wildcard for PUT. The documented wildcard for conditional DELETE is a separate capability. See [raw conditional PUT probe](../../probe_conditional_put.py). The result is maintainer-reported; raw logs were not supplied.

### Native S3 state/result matrix

Each cell is (HTTP status, resulting logical state). Assume an existing general-purpose bucket, unversioned objects, adequate permissions, valid input and no competing request. W is the new value. For successful PUT, preserve the returned new ETag and other relevant headers. For DELETE, preserve the status and relevant headers. The documented normal paths are:

| Native request | A: absent | M: matches e | D: differs from e |
| --- | --- | --- | --- |
| PUT | 200, W | 200, W | 200, W |
| PUT If-None-Match: * | 200, W | 412, M | 412, D |
| PUT If-Match: e | 404, A | 200, W | 412, D |
| DELETE | 204, A | 204, A | 204, A |
| DELETE If-Match: * | 404, A | 204, A | 204, A |
| DELETE If-Match: e | 404, A | 204, A | 412, D |

Sources: [AWS conditional writes, behavior](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html), [PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html), [AWS conditional deletes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html), [DeleteObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html). The conditional-delete guide describes Not Found when either precondition encounters a nonexistent object; its wording around concurrent deletes and bulk operations is not entirely precise. Treat the missing-key DELETE status as a documented expectation to spot-check on real S3, not a live-verified guarantee. A current delete marker can produce 412 for wildcard DELETE; do not generalize the unversioned table to versioned buckets.

PUT If-Match: * is not a native row: the maintainer's live test returned 501. Unsupported headers are not predicate failures.

The useful information in the native results is operation-specific:

- Unconditional PUT success does not say whether the object was created or replaced; unconditional DELETE success does not say whether an object existed.
- Create-only PUT: 200 means creation accepted; 412 means an object was present when the condition was evaluated.
- ETag-conditional PUT and DELETE: 200/204 means the matching object was replaced/deleted; 412 means a mismatch in the normal present-object case; 404 means missing in the normal existing-bucket case.
- Presence-conditional DELETE: 204 indicates removal of a present object; missing-key rejection indicates absence at the evaluation point.
- A status alone is not a universal state classifier. For example, 404 may also indicate a missing bucket; preserve the S3 error code and relevant context when available.

### Observable response values beyond status

The response is not just a success/failure flag. Native response headers may carry a fingerprint of the resulting state, a version identifier, a checksum or other metadata. Retain the complete headers rather than hard-coding a whitelist at the I/O boundary. The following is an inventory of useful documented successful-response values, not a promise that every header appears on every request.

| Observable value | PUT | DELETE | HEAD | GET |
| --- | --- | --- | --- | --- |
| HTTP status | Yes | Yes | Yes | Yes |
| ETag | New object | — | Observed object | Observed object |
| Version ID | New version, if applicable | Deleted version or delete-marker version, if applicable | Observed version, if applicable | Observed version, if applicable |
| Last-Modified | — | — | Observed object | Observed object |
| Object checksum / checksum type | When returned | — | When returned/requested | When returned/requested |
| Object content length | Not generally returned as object size | — | Observed object | Response body length (range-dependent) |
| Delete marker information | — | When applicable | When applicable | When applicable |
| Object metadata | — | — | When returned | When returned |
| Object body | — | — | — | Stream |

PUT does not document returning the previous ETag. For an ETag-conditional successful mutation, the old fingerprint is known from the supplied condition, not a second ETag returned by the server. Unconditional mutation does not establish the previous fingerprint. A rejected conditional mutation is not documented to return the actual current ETag; do not rely on this or assume it can replace a HEAD. A small live probe may be useful later. Preserve any headers and error body actually returned, including S3 error codes and request identifiers, even when the public convenience API does not use them.

Version IDs and delete-marker information should pass through intact even though version-history transitions are outside this project's logical-key state model. Native checksum support remains independent of ETag comparison. References: [PutObject response syntax](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html), [DeleteObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html), [HeadObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html), [GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html). This inventory is documentation-based; failure-header behavior has not been verified experimentally.

### Observations are state computations too

HEAD and GET do not change the logical key state. They return information about it. This is why a HEAD can implement the degenerate absence assertion and why conditional reads are useful primitives for composites.

| Request | A | M | D |
| --- | --- | --- | --- |
| HEAD | 404, A | 200 + metadata, M | 200 + metadata, D |
| GET | 404, A | 200 + body/metadata, M | 200 + body/metadata, D |
| GET/HEAD If-Match: e | 404, A | 200 + requested data, M | 412, D |
| GET/HEAD If-None-Match: e | 404, A | 304, M | 200 + requested data, D |

These are normal expected paths; HEAD/GET of a missing key can return 403 rather than 404 without ListBucket permission. A HEAD response may lack a detailed S3 error body. Conditional read missing-key precedence should be spot-checked if relied upon. Sources: [conditional reads](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-reads.html), [GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html), [HeadObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html).

### Exceptional outcomes and preservation of information

- 409 Conflict (including ConditionalRequestConflict where applicable): a competing operation interfered. Do not claim a particular final state or equate this with a rejected caller predicate. Re-observe or report contention under an explicit policy.
- 403: access denied or insufficient information to distinguish missing from forbidden; not proof of presence or absence.
- 404: interpret in request context; preserve NoSuchKey versus NoSuchBucket when available.
- 412: preserve the original condition and status. Do not infer a unique state without considering the operation and bucket configuration.
- 304: conditional read did not return a new representation; not equivalent to 412.
- Transport failure or lost response: mutation may have committed; report unknown outcome unless established otherwise. Do not blindly retry a non-idempotent operation.

The state monad's deterministic normal-path model is extended operationally with these failure outcomes and possible external transitions. No claim is made that the client can know the actual final remote state after an ambiguous commit.

### Current s3lib result-surface audit

Inspection of [Connection](../../s3lib/__init__.py) shows that parity is about results as well as request headers:

| API | Current behavior | Design implication |
| --- | --- | --- |
| put_object | Success status/headers; 412 raises PreconditionFailed | Preserve the conditional result and distinguish other errors |
| put_object2 | Success PutResult; 412 becomes None | A convenient adapter, not a complete status-preserving primitive |
| delete_object | Success status/headers; no condition parameter; non-204 goes through error helper | Add native conditions and retain rejection information |
| head_object | Returns headers on success, discards success status; non-200 goes through error helper | Need an observation path that can distinguish missing, forbidden and other errors |
| get_object / get_object2 | Underlying GET maps both 304 and 412 to no response stream plus headers | Distinct status semantics must remain available; inspect compatibility before changing adapters |

The existing [raise_http_resp_error helper](../../s3lib/utils.py) reads the error body and raises ValueError containing formatted response information rather than a structured status/header/body result. The current PUT helper consumes the 412 response body and raises PreconditionFailed; the current GET helper maps 304 and 412 to the same no-stream representation. These are examples of interpretation occurring below the public compatibility boundary. Move interpretation upward as needed while retaining the legacy public behavior. The precise new result representation is still open. The native mutation count remains six, four exposed by current request interfaces; result parity is a separate acceptance requirement.

## 5. Architecture: universal private I/O, stable public APIs

This is a refactor of the existing few layers, not an additional framework or an independent HTTP client. Keep the software simple enough to verify by inspection. The internal contract is ours to change; the public contract belongs to existing applications.

    Existing public functions       New numbered public functions
    (legacy result/exception API)  (complete native HTTP/S3 semantics)
                     |                |
                     +-------+--------+
                             |
                 Private operation functions
             _s3_put_request, _s3_get_request,
             _s3_head_request, _s3_delete_request, ...
                             |
                       _s3_request
                             |
                    _s3_request_inner
                             |
                     HTTP/TLS connection

The diagram describes responsibilities, not a requirement to preserve every private function or signature. Consolidate or remove redundant private helpers if that makes the code smaller. Do not add a generic monad class, middleware framework, new connection pool, or another layer merely to implement the mathematical model.

### Universal I/O contract

The I/O layer is responsible for making an HTTP exchange and returning its observable result without deciding whether the application-level state operation succeeded.

- Accept the method, target, query arguments, headers and streaming/replayable content needed to express a native request. Preserve the distinction between literal wildcard and quoted ETag; signing must use the actual transmitted header values.
- Return a valid HTTP response regardless of status, including 304, 404, 409, 412, 501 and other error statuses. A complete HTTP rejection is not itself a transport failure. Preserve status, headers and response body (streamed where necessary), including error bodies. Do not silently turn a response into None, a Boolean, or a generic exception in the universal I/O contract.
- Keep connection ownership, request signing, endpoint/region discovery, response completion, and transport handling centralized. A response with an outstanding body holds the connection until consumed or safely abandoned. Preserve connection reuse and existing diagnostics; do not eagerly buffer bodies merely to return a convenient result.
- Distinguish a valid response from a failure to establish or complete the exchange. In particular, a lost response after a mutation was sent may mean an unknown commit outcome. If the body of a returned response later fails while streaming, preserve the known status/headers and distinguish incomplete body delivery. Do not claim the operation failed without mutation merely because the client failed to receive a response.
- The outer request function may handle bounded region redirects and safe transport recovery, while the inner function performs the signed exchange on the connection. Exact responsibilities may be adjusted together. A retry must be justified by replayability and observable semantics, not merely the HTTP verb or a generic exception class. A repeated conditional request can return a different result after a first attempt committed; even an otherwise idempotent write may lose information about its original outcome. Keep any legacy retry behavior that cannot be changed compatibly behind its legacy path and document the distinction. New complete interfaces must not silently replay an ambiguous mutation.
- Use existing logging/counters to account for actual requests, bytes and connections, including internal retries and redirects. Do not retain an unbounded history of attempts.

A minimal candidate is to continue returning the existing HTTPResponse (or a small lifecycle-aware wrapper if needed), with transport failures represented separately. This is a design direction, not a prescribed new type or tuple signature. Do not create a second full response representation unless there is a concrete need.

### Private operation functions

The underscore-prefixed operation functions construct the operation-specific HTTP request (method, headers, query, content length, checksum/signing hints) and delegate to the universal I/O contract. They may share simple response-completion helpers, but should not each invent their own error handling, retry loops or connection lifecycle rules.

Keep the universal mechanics in one place and the operation-specific code small. A conditional DELETE should be little more than constructing the correct headers and issuing DELETE. A conditional GET should not erase the distinction between 304 and 412 before the public caller can choose how to interpret it. Do not add extra HEAD/GET requests to compensate for a response that the private layer discarded.

The private interfaces can be changed in concert with their callers. Audit all call sites, including list, copy, bulk delete, CLI and pool usage, before changing shared request behavior. Their public contracts are not exempt from compatibility just because this project is about single-key mutations.

### Public application-facing functions

There are two supported public styles:

| Public style | Contract |
| --- | --- |
| Existing functions (put_object, put_object2, get_object, get_object2, head_object, delete_object, list_bucket, list_bucket2, etc.) | Preserve signatures, return values, exception behavior, streaming ownership and other observable behavior. Implement the old projections over the revised private contract. |
| New numbered functions, where needed (put_object3 is an example) | Expose native HTTP/1.1/S3 semantics with the full meaningful response available: status, headers and body, including conditional rejections. Keep request and result semantics explicit and document resource costs. |

For example, the same underlying PUT response with status 412 can be projected to the existing PreconditionFailed exception by put_object, to None by put_object2, and to a status-preserving result by a future put_object3. These are different public projections of one native exchange, not three implementations of PUT. The same principle applies to conditional reads, HEAD and DELETE. Numbered function names are examples, not a decision that every verb requires another version. The exact public return representation, parameter names, and whether non-predicate HTTP errors are returned or raised with a complete response remain to be designed.

Preserve the existing public APIs rather than replacing them. Do not require applications to migrate to the new numbered functions. If a legacy behavior is unsafe or cannot be preserved while fixing a defect, identify it and seek a deliberate compatibility decision rather than silently changing it.

### Composite functions

Build composites on the complete native operation semantics, not on legacy projections that discard information. They may use the same private primitives as the new public functions; they need not call a public wrapper just to reuse the implementation. Keep each composite a short, inspectable sequence on the caller's existing connection or lease.

A composite's result is its logical outcome plus any relevant native response information, not a fabricated HTTP response. For example, a replace-only operation can report that the key was absent based on HEAD without pretending a PUT occurred. An absence assertion is an observation. Keep retry policy explicit, bounded and compatible with streaming input. Do not conflate a precondition rejected by S3 with a transport failure or a locally rejected predicate.

### Existing implementation and refactor boundary

Source inspection confirms that _s3_request already returns an HTTPResponse after redirect/retry handling, and _s3_request_inner already performs the signed exchange and tracks the outstanding response. The main opportunity is to make the contract consistent and remove duplicated interpretation in the operation helpers, not to rewrite working HTTP/TLS mechanics for their own sake. The existing outer function retries several transport exceptions (including ValueError) without distinguishing ambiguous conditional mutation outcomes; review that behavior deliberately. Existing connection lifecycle code is sensitive to response completion and socket reuse, so avoid unrelated changes.

This is a design-only proposal. No private signatures, public signatures, retry policy, or response wrapper implementation have yet been selected or changed.

## 6. Delivery plan

Let L be the set of directly exposed s3lib semantics, S the documented native S3 subset, and T the target semantic universe defined above. Today L is a proper subset of S, which is a proper subset of T.

### Milestone 1: native parity (L = S)

First establish the universal private I/O contract and adapt existing public functions without breaking compatibility. Then expose the missing native request and result semantics through the smallest appropriate public surface, using numbered functions where the richer contract differs from existing behavior. This can be delivered in small inspectable commits; it does not require completing composites first.

Expose the two missing single-key conditional delete forms: present and matching ETag. Achieve result parity as well as request parity: retain meaningful native status, error and response-header distinctions without forcing callers to issue another request. Preserve the unconditional delete behavior. Pass the condition through the signed request, with wildcard and literal ETag encoding distinguished. No preliminary observation or emulation is needed. Audit response/status behavior and consistency with the existing PUT interfaces before choosing signatures. Check native conditional bulk delete, copy and multipart support separately rather than silently expanding the scope of this single-key table.

### Milestone 2: semantic completeness (L expanded by composites = T)

Add only the smallest composable basis necessary to cover the remaining semantics. Every composite must preserve its specified state transition and observable result within the state model. Do not manufacture HTTP statuses for local decisions: a composite result can be a logical outcome plus the relevant underlying response(s), with bounded storage. It may incur additional requests; callers must knowingly select that cost. Do not claim a single atomic S3 request where there is a client-side algorithm. A successful conditional commit can nevertheless be atomic at the logical-key level.

## 7. Candidate composite construction (not a public API proposal)

A general approach is optimistic concurrency control:

1. Observe the key with HEAD if only existence/ETag is needed, or GET if the body is needed. A confirmed missing key is distinct from permission failure or an unknown result.
2. Evaluate the caller's predicate on the observed state. Reject if false. Compute or obtain the requested new value if necessary.
3. If writing from absence, use a create-only PUT. If writing or deleting a present key, use a conditional mutation with the observed ETag. For a permitted no-op, the authoritative observation can be the linearization point.
4. If the observation is invalidated by contention, report a conflict or repeat from a fresh observation according to an explicit retry policy. Never silently substitute a new caller-supplied expected ETag. Re-evaluate the original predicate and recompute derived output on each retry.

This construction is a candidate demonstration of coverage by inspection, not yet a validated implementation. The compare-and-commit step must use an atomic service-side condition; a HEAD followed by an unconditional PUT or DELETE is not sufficient.

For an absent-only delete, the semantics reduce to an assertion of absence with no state change, not a demand to create a version-history delete marker. This is race-safe as a logical-key no-op but is not a promise that the key remains absent after the call returns. Likewise a no-op set when the desired state is already observed can linearize at the observation. Whether to expose a separate ensure-value operation (avoid unnecessary transfer/writes) is open; if it compares fingerprints, use the native S3 ETag model and a caller-supplied or otherwise already available compatible ETag. Do not add a stronger fingerprint scheme or fetch object bodies merely to strengthen equality.

## 8. Resource cost contracts

Semantic equivalence does not imply resource equivalence. For each public operation (primitive or composite), publish the following as part of its API contract, not just as a benchmark:

- **Memory:** peak library-owned auxiliary memory in bytes or in terms of configured buffer sizes, with asymptotic dependence on object size, key count, concurrency and retries. Separately disclose caller-owned inputs, materialized return values, caller transformation state and any disk spooling. No hidden whole-object buffering.
- **Compute:** local CPU work as a function of input/output size, including encoding, checksumming, signing, copying and streaming. Separate caller transformation cost from library overhead; document extra full-body passes if required.
- **Round trips:** total S3 requests and sequential request/response dependencies on each path. Parallel requests, if ever used, reduce dependency depth but not total request count. Count application-level HTTP requests, not TCP packets or handshakes.
- **Transit:** application object-body bytes uploaded to S3 and downloaded from S3, separately. Count attempted transfers, including discarded or retransmitted bodies, not merely committed data. Headers, signing, error bodies and other protocol overhead are additional. Where relevant, disclose local disk I/O separately. Transit is not a dollar-price estimate.
- **Connection lifetime:** whether a response holds a connection, when it becomes reusable, and whether the operation needs another connection or handshake. Separate S3 request counts from TCP/TLS establishment. On a healthy, warm connection, the target is zero new connections for the normal path; on a cold connection, one establishment for the whole sequence, absent redirects, failures or server-requested closure.

### Notation and assumptions

- N = byte length of the current object body, zero if absent; W = byte length of the proposed new body (after encoding, not character count).
- B = configured bound on live streaming buffers and fixed per-request bookkeeping. O(B) = O(1) in N, W, key count and retry count, assuming fixed concurrency and bounded header sizes.
- All rows below are proposed normal-path contracts for one attempt, one key, one in-flight logical operation, and an upload that fits a single PUT. They are design targets, not measured guarantees of the existing implementation. Memory bounds assume streamable input/output and, for derivation, a bounded-state transformation. A replayable stream or bounded-RAM disk spool may be needed; if a spool is used, disclose its peak disk cost (potentially O(N + W)) and I/O.
- HEAD, GET, PUT and DELETE denote S3 requests. A plus sign means sequential requests. For the algorithms in this table, total request count equals sequential request count. CPUT and CDELETE mean an atomic conditional request, with the applicable caller-supplied or observed validator or absence condition.
- Upload/download columns count object payload only. Zero does not mean zero network traffic. The cost of producing a supplied value or running the caller's transform is not included in library-owned memory. Local compute is library-side work only, with fixed-size keys, headers and validators; add the caller's transformation cost separately. O(1 + W) or O(1 + N + W) includes bounded fixed overhead and linear streaming/checksum work, not a claim about exact CPU time or S3-side compute.

### Successful-path cost matrix

The rows correspond one-to-one to the coverage matrix. A / M / D denote the allowed current-state classes from section 3. Where costs differ by current state, both paths are shown. This is a candidate efficient construction, not a commitment to API names or retry behavior.

| Effect | Condition | S3 request sequence | Round trips | Upload bytes | Download bytes | Auxiliary memory | Local compute |
| --- | --- | --- | ---: | ---: | ---: | --- | --- |
| Set | Any | PUT | 1 | W | 0 | O(B) | O(1 + W) |
| Set | Absent | CPUT | 1 | W | 0 | O(B) | O(1 + W) |
| Set | Present | HEAD + CPUT | 2 | W | 0 | O(B) | O(1 + W) |
| Set | ETag matches | CPUT | 1 | W | 0 | O(B) | O(1 + W) |
| Delete | Any | DELETE | 1 | 0 | 0 | O(B) | O(1) |
| Delete | Absent | HEAD (no-op) | 1 | 0 | 0 | O(B) | O(1) |
| Delete | Present | CDELETE | 1 | 0 | 0 | O(B) | O(1) |
| Delete | ETag matches | CDELETE | 1 | 0 | 0 | O(B) | O(1) |
| Derive | Any | GET + CPUT | 2 | W | N | O(B)* | O(1 + N + W) |
| Derive | Absent | CPUT (derive locally from absence) | 1 | W | 0 | O(B)* | O(1 + W) |
| Derive | Present | GET + CPUT | 2 | W | N | O(B)* | O(1 + N + W) |
| Derive | ETag matches | conditional GET + CPUT | 2 | W | N | O(B)* | O(1 + N + W) |
| Set | Present and ETag differs | HEAD + CPUT | 2 | W | 0 | O(B) | O(1 + W) |
| Set | Absent or ETag differs | HEAD + CPUT | 2 | W | 0 | O(B) | O(1 + W) |
| Set | Absent or ETag matches | HEAD + CPUT | 2 | W | 0 | O(B) | O(1 + W) |
| Delete | Present and ETag differs | HEAD + CDELETE | 2 | 0 | 0 | O(B) | O(1) |
| Delete | Absent or ETag differs | HEAD (A); HEAD + CDELETE (D) | 1 or 2 | 0 | 0 | O(B) | O(1) |
| Delete | Absent or ETag matches | HEAD (A); HEAD + CDELETE (M) | 1 or 2 | 0 | 0 | O(B) | O(1) |
| Derive | Present and ETag differs | GET + CPUT | 2 | W | N | O(B)* | O(1 + N + W) |
| Derive | Absent or ETag differs | GET + CPUT | 2 | W | N | O(B)* | O(1 + N + W) |
| Derive | Absent or ETag matches | GET + CPUT | 2 | W | N | O(B)* | O(1 + N + W) |

\* Conditional on a bounded-state streaming transform and bounded-memory handling of its output; not a guarantee about arbitrary caller code. If the transform needs to read the whole object before producing output, it must own that memory or use external storage. If a length/checksum must be known before PUT, use a replayable input or explicitly documented bounded-RAM spool rather than silently accumulating the output. A GET that establishes absence transfers no object body. A derive-from-absence optimization can compute before contacting S3, so it may run the transform even if the create-only PUT is rejected.

### Connection reuse and stream ownership

The connection cost is common to the successful-path rows above. All are designed to work on one existing connection (or one existing pool lease) with no new TCP/TLS establishment on the warm, healthy path. The table describes sequential requests, not simultaneous streams.

| Request pattern | Connection lifetime | Normal new connections (warm / cold) |
| --- | --- | --- |
| PUT, DELETE, HEAD | Response completed before return; connection reusable | 0 / 1 |
| HEAD + conditional mutation | Complete HEAD, then mutate on the same connection | 0 / 1 |
| GET + conditional PUT | Finish or safely dispose of GET before starting PUT; reuse the same connection if GET completed normally | 0 / 1 for a fully consumed GET |
| Rejected or abandoned streaming GET | Release promptly; if the response is incomplete, discard/close the unsafe connection rather than draining an unbounded body | May require reconnect on the next request |

A single HTTP/1.1 connection cannot safely start the next request while an earlier response is outstanding. For a derived write, a bounded-memory temporary file is one possible way to consume the GET and prepare replayable output before issuing PUT on the same connection. This avoids a second connection at the cost of local disk I/O; it is an implementation option, not an approved requirement to spool every operation. Do not hold one lease while acquiring another merely to pipe a GET into a PUT. If an operation deliberately uses a second connection, disclose that cost and justify it separately.

Follow the existing [Connection and S3ByteStream](../../s3lib/__init__.py) and [ConnectionPool / ConnectionLease](../../s3lib/pool.py) lifecycle contracts. A stream holds the connection until its response is exhausted or safely abandoned. A completed stream should allow reuse; an early exit must not leave a dirty connection available for reuse. The pool already uses readiness checks and discards unready returned connections. Keep connection ownership explicit, and do not change the lifecycle machinery just to implement a composite. Server-requested closure, redirects and transport errors are legitimate exceptions to reuse. A connection being ready for a new request does not necessarily mean its original TCP socket remains open.

### Rejection, no-op and retry costs

| Path | Round trips | Upload | Download |
| --- | ---: | ---: | ---: |
| Native conditional PUT rejected | 1 | 0 to W | 0 |
| Native conditional DELETE rejected | 1 | 0 | 0 |
| HEAD-based composite rejects observed condition | 1 | 0 | 0 |
| GET-based composite rejects observed condition | 1 | 0 | 0 to N |
| HEAD-based absence assertion succeeds | 1 | 0 | 0 |
| HEAD + conditional PUT loses race at commit | 2 | 0 to W | 0 |
| GET + conditional PUT loses race at commit | 2 | 0 to W | N |
| HEAD + conditional DELETE loses race at commit | 2 | 0 | 0 |

Do not promise zero upload on a failed conditional PUT: a client may already have sent the entire request body when the service rejects it. A GET-based rejection can avoid consuming an unwanted body, but bytes may already be in flight; draining versus closing a connection also affects transit and connection reuse. A conditional GET can reject at the service without sending the object body.

For r additional attempts after an initial attempt, total requests are the sum of requests actually made in each attempt (at most 2(r + 1) for the simple two-request composites above, excluding other transport/multipart requests). Payload transit is the sum of bytes actually sent and received across attempts. With unchanged size bounds N and W, a full read-modify-write can cost up to (r + 1)N download and (r + 1)W upload. Peak auxiliary memory must remain O(B), not grow with r. Without a retry limit or deadline, total time and transit are unbounded under contention. Document the retry budget and whether the caller or library owns retries; never retry an ambiguous non-idempotent commit as if it were a known rejection.

### Current implementation audit and measurement

The existing code is not yet proven to meet every target. In particular, the current PUT path in [s3lib/__init__.py](../../s3lib/__init__.py) reads an entire special/non-seekable file into memory in some content-length fallback paths, explicitly marked TODO. This is O(W), not O(1). String encoding and checksum preparation can also allocate object-sized copies; audit those paths separately from streaming byte/file input. Do not advertise a blanket fixed-memory guarantee until these cases are addressed or explicitly excluded from a documented streaming contract.

For each implemented operation, add the resource contract to its public documentation. Establish buffer bounds, compute passes, request sequences and stream ownership by inspection. Use the existing connection log and statistics to spot-check actual requests, bytes and connection reuse, rather than building a new measurement framework. Multipart operations, redirects, authentication, reconnects and transport retries require separate request and transit accounting; they are not included in the single-PUT table.

## 9. Acceptance and verification

The immediate goal is simple, inspectable code. Use ordinary code review and a small number of representative checks with existing tools. Formal verification and exhaustive test infrastructure are deferred, not requirements for merging the design or implementing the first milestone.

### Review by inspection

- Every public operation has a defined effect, condition, result (including distinguishable rejection paths) and resource cost contract (memory, compute, requests, directional transit and connection lifetime).
- Native operations directly use the native request; composites are short, explicit sequences of existing primitives. Verify that every mutation based on an observation is guarded by the appropriate atomic service-side condition.
- Follow each control path, including rejection and exceptions: no hidden whole-object buffers, unbounded accumulation, unsafe retries or leaked response/lease. Complete or safely close each response before reusing its connection.
- Preserve existing public signatures, return shapes, exception behavior and stream ownership. Use existing tests for ordinary regression coverage; review private call sites affected by the refactor, not just PUT and DELETE. Verify that the complete native result is available without an extra request and that the legacy adapters project it as before. Add focused tests for new conditional delete headers and success/rejection behavior, plus a representative conflicting update when implementing composites. Do not require an exhaustive test suite for every Cartesian-product row or a new concurrency test harness.

### Spot-check with existing connection diagnostics

Use the existing connection log described by the maintainer: correlate requests and transferred bytes by request ID and group requests by connection ID. Use existing connection statistics (connects, requests, redirects) as a cross-check. The source also exposes socket identity and debug connection-close messages; use those to distinguish physical connection reuse from reuse of a logical connection object if needed. Do not add new logging infrastructure merely to verify this feature.

| Representative sequence | What to look for |
| --- | --- |
| Several native mutations on one warm connection | One request per mutation, expected payload bytes, distinct request IDs but the same physical connection ID |
| HEAD + conditional PUT | Two sequential requests, no old object body downloaded, one upload, same healthy connection |
| GET + conditional PUT | Two sequential requests, one old body download and one new body upload, same healthy connection after GET is consumed |
| Rejected conditional request | Expected failure and request count; no unnecessary follow-up or reconnect when response was consumed and connection remains healthy |
| Early exit from a GET, followed by another request | No leaked response or lease, no forced full-body drain, no reuse of an unsafe socket; reconnect if necessary |

Use the existing logs to explain deviations (redirect, retry, server close, etc.), not to impose a universal handshake count under failure. These are illustrative checks, not a requirement to implement all composites before native parity. No new diagnostics have been implemented or run as part of this design-only change. The exact request-ID/connection-ID log format should be confirmed when running the checks; current master source inspection confirms socket identity, debug logs and connection counters, not the full structured log schema.

## 10. Open design questions and deferred work

- Select a minimal API basis covering the agreed predicate universe, including the distinction between present-and-different and absent-or-different.
- Select the smallest universal private response contract and the exact new numbered public signatures. Decide which existing helpers can be consolidated. Select the public result representation and compatibility adapters for the state/result model (applied, no-op, missing, mismatch, other condition false, conflict, unknown outcome), retry ownership and whether the caller can supply a replayable streaming transformation. A callback may run more than once; external side effects cannot be made atomic with S3 by this algorithm.
- Decide how to express desired-state reconciliation (skip writes when the desired ETag is already observed) and how the caller supplies a compatible desired ETag when needed. Use native ETag equality; stronger fingerprinting, metadata equality and revision identity are explicitly outside this design.
- Spot-check AWS behavior relevant to each implementation milestone (including absence, permissions, conflict responses and headers/error bodies on rejected conditional requests). Version-history semantics remain out of scope. Do not generalize to S3-compatible providers without checking their guarantees.
- Keep prefix/multi-key rectification separate. It must preserve bounded memory; a candidate is a streaming merge of sorted desired keys and a sorted listing. A sequence of single-key commits is not an atomic multi-key transaction.

The architectural direction and compatibility policy are agreed; exact implementation, new public signatures and retry policy remain open.
