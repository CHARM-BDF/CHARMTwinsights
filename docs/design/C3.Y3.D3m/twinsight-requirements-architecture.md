# TwinSight Requirements and Architecture Design

**Deliverable:** C3.Y3.D3m-D (milestone C3.Y3.M3m, month 27)
**Component:** C3 TwinSight — PCX backend system
**Responsible organization:** UNC (co-developing with UAB)
**Status:** DRAFT — November 2026

---

## 1. Introduction

### 1.1 Purpose

TwinSight is a backend system supporting CHARM and other components of the Pediatric Care eXpansion (PCX): a repository of models, embeddings and synthetic patient data, with APIs to import data, query and export it, and run analyses and patient-similarity measures against selected cohorts. This document defines TwinSight's requirements and initial architecture for v1.0, the first design in the Year 3 cycle of design, prototype, refined design and reference implementation.

### 1.2 Design Summary

TwinSight already hosts a **model registry**: contributors package a model as a container with machine-readable input and output specifications, and TwinSight runs it on request. v1.0 extends it with standard cohort-level inputs and outputs, and adds:

- a **metric registry**, in which each registered similarity metric pairs a hosted embedding (or similar vector-emitting) model with a declarative comparison measure; and
- an **embedding registry**, which holds the patient vectors produced by each metric's model, generated automatically when a cohort is created and indexed for search.

![Figure 1. The three registries and how they relate.](figures/fig1-registries.png)

*Figure 1. The model, metric and embedding registries, and how they relate.*

Cohorts, already first class in TwinSight, connect the three. Models take cohorts as input, searches and analyses produce new named cohorts, and registered metrics embed new cohorts as they are created. Contributors can add a model, a similarity metric, or both without changing TwinSight's code. FHIR remains the system of record.

Similarity metrics are declarative. A metric names an embedding model, one of four base metrics that the vector database computes natively, and transforms from a fixed library. With these pieces TwinSight can support cosine similarity, weighted and learned distances, Hellinger distance, and KL divergence over probability-valued embeddings, without running contributed code during search (Section 4.2).

For privacy, TwinSight labels data and leaves enforcement to the deployer. Patients carry a data privacy class, and responses state the classes of the patients they contain. TwinSight computes these labels itself, so models cannot omit them, and the deployer's gateway can apply its own policy (Section 7).

As an example (Section 6.1), with a trajectory-embedding metric and a condition-profile metric registered, a researcher can find patients whose course resembles a given patient's, save them as a cohort, and then search within that cohort for the closest condition profiles.

### 1.3 Scope and design principles

This document covers requirements, architecture, a draft API contract, search design, the security and privacy plan, and the prototype plan. Design principles:

- **A deployable reference backend:** a self-contained `docker compose` stack that partners stand up and extend in their own environments.
- **Fits the deployer's governance:** TwinSight works with the deployer's existing authentication and access control (Section 7.2) and supplies the privacy labels and access logs their policies need.
- **Research support:** similarity results and model outputs support cohort discovery, method comparison and hypothesis generation, with provenance attached.
- **API first:** the web UI, the MCP server for AI agents, and contributors' applications are all built on the same API.

### 1.4 Audience

This document is intended for data scientists, data engineers, project managers and other stakeholders involved in the design and development of TwinSight.

---

## 2. Current State

TwinSight currently stores and searches FHIR data, generates and imports cohorts, runs registered models, and finds similar patients by rule-based feature overlap. v1.0 builds on this stack, which runs as a single `docker compose` deployment.

| Capability | Implementation |
|---|---|
| FHIR R4 storage and search | HAPI FHIR server on PostgreSQL |
| Cohorts | Cohort labels as FHIR `meta.tag`, with a FHIR `Group` per generated cohort; patients may belong to several |
| Synthetic data | Synthea service with a batched job queue |
| External import | FHIR bundle ingest with identifier isolation and idempotent re-ingest; DSTU2 converted to R4 |
| Model registry | Containerized models with validated LinkML input/output specifications; Python and R templates |
| Analytics | Python and R statistics services |
| Rule-based similarity | Feature-weighted "find similar patients" over demographics, conditions, medications and procedures, with sub-scores |
| Export | Cohort export as FHIR NDJSON |
| Agent access | MCP server for cohort generation, patient queries and model execution |
| Public API | FastAPI router in front of all services |

There is currently no support for vector-based similarity search, or for related approaches such as divergence measures over distributional representations.

---

## 3. Requirements


Section 4.2 below describes how these new requirements fit together. Groups are organized by: (a) import; (b) filter, query and export; (c-i) running an externally specified analysis and (c-ii) an externally specified similarity metric against selected data; plus the repository. Requirements are provisional: **Core** items are those identified as highest priority and actionable, **Candidate** items are potential features to be refined with collaborating teams.

**A. Import**

| ID | Requirement | Priority |
|---|---|---|
| A1 | Import FHIR R4 bundles; DSTU2 by conversion. *(exists)* | Core |
| A2 | Generate synthetic patients into a named cohort. *(exists)* | Core |
| A3 | Register containerized models with LinkML I/O specifications. *(exists)* | Core |
| A4 | Record a data privacy class for every patient at import or generation (Section 7.3). | Core |
| A5 | Import precomputed vectors for a registered metric in place of a hosted embedding model. | Candidate |

**B. Filter, query and export**

| ID | Requirement | Priority |
|---|---|---|
| B1 | FHIR search and record retrieval, scoped to cohorts. *(exists)* | Core |
| B2 | Export a cohort as FHIR NDJSON. *(exists)* | Core |
| B3 | Serialize a patient or cohort from FHIR into a form embedding models can more easily ingest (Section 4.6). | Core |
| B4 | Similarity search: given a registered metric and a query patient or vector, return the most similar patients. | Core |
| B5 | Restrict a search to a cohort. | Core |
| B6 | Combine a patient's several vectors into one score. | Candidate |
| B7 | Return each result's score and the privacy class of patient-level responses. | Core |
| B8 | Save a search result as a new, named cohort. | Core |
| B9 | Export a metric's stored vectors. | Candidate |
| B10 | Retain the existing feature-based similarity unchanged. *(exists)* | Core |

**C-i. Contributed analyses**

| ID | Requirement | Priority |
|---|---|---|
| C1 | A standard `Cohort` model input type that references an existing (simulated or ingested) cohort; models receive its patients as FHIR bundles, or as serialized records when the input's `serialize` flag is set. | Core |
| C2 | Standard model output types: `PatientSet` (patient IDs and a new cohort name, used when analyses define new cohorts), `PatientScores` (per-patient values or scores already supported by models) and `PatientVectors` (per-patient embeddings). | Core |
| C3 | `PatientSet` outputs create new named cohorts; `PatientVectors` outputs are stored for their metric; `PatientScores` are returned to the caller as today. | Core |

**C-ii. Contributed similarity metrics**

| ID | Requirement | Priority |
|---|---|---|
| M1 | Register a similarity metric as a hosted embedding model plus a base metric and transforms from a fixed library. | Core |
| M2 | Accept a metric only if its embedding model's declared output meets the metric's constraints. | Core |
| M3 | Embed each new cohort with all registered metrics, asynchronously and only for patients not yet embedded. | Core |
| M4 | Build and maintain each metric's index, with visible status. | Core |
| M5 | Report similarity scores in the metric's natural units. | Core |


## 4. Architecture

### 4.1 Overview

![Figure 2. TwinSight v1.0 architecture. Gray components exist today; teal components are new in v1.0.](figures/fig2-architecture.png)

*Figure 2. TwinSight v1.0 architecture. Gray components exist today; teal components are proposed here.*

The primary new components are:

- **Similarity service**: Hosts the metric and embedding registries, runs embedding when cohorts are created, manages indexes and executes searches.
- **Serialization service**: Converts a patient's or cohort's FHIR records into a model-ready form.
- **PostgreSQL + pgvector**: Similarity service vector and metadata store.

### 4.2 Three registries

The three registries are shown in Figure 1 (Section 1.2).

**Model registry (existing, extended).** Models gain a standard input type and three standard output types, defined in LinkML:

| Type | Shape | Handling |
|---|---|---|
| `Cohort` (input) | A cohort reference and a `serialize` flag | Patients delivered as FHIR bundles, or as serialized records |
| `PatientSet` (output) | Patient IDs and a new cohort name | Creates the cohort (e.g. a down-sampled cohort) |
| `PatientScores` (output) | Per-patient named values | Returned; covers analyses generally |
| `PatientVectors` (output) | Per-patient embeddings | Stored for the metric that ran the model |

An analysis is a model run with a `Cohort` input. Models that use none of these types behave as today.

**Metric registry (new).** A similarity metric is a **declaration** naming a hosted embedding model and how to compare its outputs: one of four base metrics the vector database computes natively (cosine, Euclidean, Manhattan and inner product), plus transforms applied to stored and query vectors, which supports additional metrics (below). For example:

```yaml
name: condition-profile-kl
version: 1
embedding_model: topicprof:2.1      # registered model with PatientVectors output
applies_to:
  value_constraint: probability_simplex
base_metric: inner_product          # cosine | inner_product | l2 | l1
stored_transform: [smooth(1e-6), renormalize, log]
query_transform: [identity]
report_as: neg_entropy(query) - score
```

Transforms come from a fixed library (smoothing, renormalization, log, square root, normalization, per-feature weighting, a fixed linear map supplied with the declaration, and entropy augmentation), so comparisons run inside the database without contributed code. We cannot know in advance which embedding models TwinSight will host, but many useful measures produce the same ranking as a base metric applied to transformed vectors. Four base metrics and a few transforms are enough to support the measures below:

| Measure | Suits | Declared as | Search |
|---|---|---|---|
| Cosine similarity | General learned embeddings | `cosine` | Indexed |
| Euclidean distance | General embeddings; standardized features | `l2` | Indexed |
| Weighted Euclidean | Interpretable features with chosen emphasis, e.g. weighting conditions over demographics | `l2`; scale each feature *i* by √*w*ᵢ | Indexed |
| Mahalanobis or learned distance | Correlated features; a distance learned from labeled patient pairs | `l2`; linear map *L*, where the distance matrix is *L*ᵀ*L* | Indexed |
| Manhattan; Hamming on binary code profiles; total variation on distributions | Count and presence vectors; distributions | `l1` | Indexed |
| Dot product | Models trained for dot-product retrieval; learned projections | `inner_product` | Exact |
| Hellinger distance; Bhattacharyya coefficient | Probability profiles | `l2`; square root (since ‖√*p*‖ = 1, both rank identically to Euclidean distance between √*p* and √*q*) | Indexed |
| Cross-entropy; KL divergence D(p‖q), query *p* | Probability profiles | `inner_product`; stored: smooth, log. The inner product of *p* with log *q* ranks identically, since Σ *p* log *p* depends only on the query | Exact |
| Reverse KL divergence D(q‖p) | Probability profiles | `inner_product`; query (log *p*, −1), stored (*q*, Σ *q* log *q*), whose inner product is −D(q‖p) | Exact |

Metrics based on true distances (cosine, Euclidean, Manhattan) use an HNSW index, the standard approximate method for these distances. Approximate indexes are less reliable for inner products, so inner-product metrics use exact search, which is affordable at the low dimensions typical of probability profiles and cheaper still when searches are limited to specific cohorts. Each metric reports scores in its own units (M5), converted from the base metric as declared in `report_as`.

Registration checks the model's declared output against the metric's constraints (for example, probability-valued output for the KL and Hellinger families), embeds existing cohorts, and builds the index. Measures with no such reduction, such as Jensen–Shannon divergence, Wasserstein distance, dynamic time warping over trajectories or ontology-based phenotype similarity, can be provided as models that take a `Cohort` input and return `PatientScores` (C1–C3). The existing feature-based similarity (B10) also remains available.

**Embedding registry (new).** Each registered metric has its own store of patient vectors, indexed up to 2,000 dimensions (4,000 at half precision). When a cohort is created (by generation, import, a saved search or a `PatientSet` output), each registered metric runs its embedding model on any of the cohort's patients it has not yet embedded.

### 4.3 Data model

New entities, all in the vector database:

| Entity | Key fields |
|---|---|
| Metric | Name, version, embedding model and version, dimension, base metric, transforms, constraint, index status |
| Vector | Metric, patient reference, vector, optional metadata |
| Patient privacy class | Cache of each patient's FHIR privacy tag, filled when vectors are written and refreshed from FHIR |

Cohorts remain the unit of grouping. Where cohort membership is stored is an open question (Section 8.2).

### 4.4 Similarity search

![Figure 3. One search path, two metrics.](figures/fig3-similarity-query.png)

*Figure 3. Similarity search with a cosine metric over 768-dimensional embeddings and KL divergence over 50-dimensional probability-valued embeddings.*

Each metric's stored transforms (Section 4.2) are applied as vectors are written, and its query transform at search time; values that would break a transform are rejected by the metric's constraint. The search itself is either an HNSW index lookup or an exact scan, depending on the base metric.

A search names a registered metric, a query (a patient or a vector), an optional cohort and *k*. The service applies the metric's query transform, searches, converts scores to the metric's units, and returns the most similar patients, optionally saving them as a new named cohort.

### 4.5 Principal flows

**Register a metric.** A contributor registers an embedding model, then a metric that names it. TwinSight embeds existing cohorts and builds the index.

**Create a cohort.** A cohort created by generation, import, a saved search or a `PatientSet` output is embedded by each registered metric.

**Search.** As in Section 4.4; results are returned or saved as a cohort.

**Analyze.** Certain operations may be considered "analyses" beyond embedding generation or search queries; for example a 2-D projection for visualization purposes, or risk calculations. The new standard input and output types will facilitate their use and allow for potential storage and retrieval of result artifacts.

### 4.6 Technology choices

- **PostgreSQL with pgvector:** HNSW indexing for cosine, L2 and L1, and exact search for inner product; partial indexes so each metric's vectors are indexed separately in one table; a database TwinSight already runs. 
- **Serialization:** the serialization service converts FHIR into event sequences, one row per clinical event (patient, time, code, value), the native input of many trajectory models. MEDS is a likely format, used as a plain serialization without a curated code hierarchy; serialized records are passed to models as JSON, with batching or file references for large cohorts to be settled in the prototype.
- **LinkML** for model specifications and the standard input and output types, as today.

---

## 5. API Contract (Draft)

Existing routes are retained, including cohort listing and deletion (`/synthetic/synthea/list-all-cohorts`, `/synthetic/synthea/delete-cohort/{id}`), FHIR export (`GET /export/fhir`) and model execution. The new routes are below; payloads are illustrative and will be fixed in the prototype. A route listing a cohort's members depends on where membership is stored (Section 8.2).

| Group | Routes | Purpose |
|---|---|---|
| Metrics | `POST/GET /metrics`, `GET/DELETE /metrics/{name}`, `GET /metrics/{name}/vectors` | Register and describe metrics; embedding and index status; export a metric's vectors |
| Similarity | `POST /similarity/search` | Search; optionally save results as a cohort |
| Serialization | `GET /serialize/patients/{id}`, `POST /serialize/cohorts/{name}` | Serialize a patient or cohort |

**Example: similarity search**

```json
POST /similarity/search
{
  "metric": "condition-profile-kl",
  "query": {"patient": "Patient/123"},
  "cohort": "picu-synth",
  "k": 20,
  "save_as": "picu-like-123"
}
```

```json
{
  "results": [{"patient": "Patient/88", "score": 0.142, "score_name": "kl_divergence",
               "privacy_class": "synthetic-simulated"}],
  "saved_cohort": "picu-like-123",
  "privacy_class": "synthetic-simulated",
  "provenance": {"metric": "condition-profile-kl@1", "embedding_model": "topicprof:2.1"}
}
```

---

## 6. Exploration

To avoid designing around a single model, we surveyed the likely range of representations, measures and analyses and asked what each requires of the API.

| Property of candidates | Examples | Design element (requirements) |
|---|---|---|
| Representations differ in dimension and are not comparable | Trajectory models (MOTOR, CLMBR, ETHOS), code-frequency baselines, text embeddings | Each metric owns its embeddings; no cross-metric comparison (M1, M4) |
| Some representations are distributions | Topic or phenotype-profile models | Metrics with transforms (M1, M2) |
| One patient, many representations | Per time window; per clinical domain | Optional vector metadata; score combination (B6) |
| Retrieval is sometimes learned | Modern Hopfield networks; learned projections | Projections inside the embedding model; inner-product search (M1) |
| Similarity over interpretable, weighted features | Overlap of conditions, medications, age band | Existing feature-based similarity (B10) |
| Some similarity is not vector-based | Ontology-based phenotype similarity (HPO); temporal pattern matching | Models with a `Cohort` input returning `PatientScores` (C1–C3) |
| Trajectory models expect event sequences | FEMR-family and generative timeline models | Serialization service; `serialize` flag (B3, C1) |
| Analyses select and score patients | Down-sampling, cohort discovery, risk scoring, 2-D projection | `PatientSet` and `PatientScores` outputs (C2, C3) |
| Small cohorts are the norm | Rare and undiagnosed disease | Cohort-restricted search; searches saved as cohorts (B5, B8) |

### 6.1 Worked example: two representations, two metrics

Two metrics are registered against a synthetic intensive-care cohort: `motor-ped-cosine`, pairing a trajectory model's 768-dimensional embedding with cosine similarity, and `condition-profile-kl`, pairing a topic model's 50-dimensional distribution with KL divergence. The KL metric is accepted because the topic model declares probability-valued output; its vectors are stored as log-probabilities and searched by inner product. Both embed the cohort on registration, and any later cohort automatically. A cosine search saved as a cohort can restrict a KL search: *among patients with a similar course, whose condition profile is closest?*

### 6.2 Carried forward to the month-33 design

- How cohort membership is stored. Currently cohorts are stored as FHIR Group resources in the HAPI FHIR database; if this presents issues with scalability or reuse we may move cohort membership to a dedicated sidecar database.
- How serialized cohorts are passed to models at scale. TwinSight's primary data storage is standards-compliant FHIR, which is not well suited to model inputs. We will investigate possible serialization formats, including the MEDS format for which conversion utilities are available. However, these converted formats may be large and difficult to pass to the model server over the existing REST paradigm. We will investigate the possibility of shared data mounts between backend services, but this provides a separate route for data into models' execution sandboxes, and note this as a backup plan with potential security implications.
- Whether the standard types cover the analyses contributors bring. The model server already requires LinkML-based input and output schema definitions, providing a small set of common targets benefits model developers with increased reusability and TwinSight with more predictable model output.

---

## 7. Security and Privacy Plan

### 7.1 Approach

TwinSight supports privacy-preserving use without enforcing a particular policy. It makes the sensitivity of each response explicit and machine-readable, and logs access. Enforcement is left to the deploying environment, which already manages identity and policy.

### 7.2 Trust boundary

TwinSight runs behind the deployer's gateway (e.g. an OpenID Connect proxy, SMART on FHIR, or a private network), performs no authentication itself, and records any caller identity the gateway passes.

### 7.3 Data classification

Patients carry a **data privacy class**, recorded at generation or import by extending the existing `urn:charm:datatype` tag:

| Class | Meaning |
|---|---|
| `synthetic-simulated` | Generated from rules or simulation |
| `synthetic-learned` | Generated by a model trained on real patients |
| `real-deidentified` | Real data with direct identifiers removed |
| `real-identifiable` | Real data that may identify individuals |

Untagged patients are treated as `real-identifiable`. Existing `synthetic` data maps to `synthetic-simulated` and `external` data to `real-deidentified`.

### 7.4 Label propagation through lineage

![Figure 4. TwinSight computes labels from patients and input cohorts; models do not carry them.](figures/fig4-privacy-lineage.png)

*Figure 4. TwinSight computes labels from patients and input cohorts; models do not carry them.*

Privacy classes are stored on patients, and TwinSight adds them to responses. Contributed models do not carry labels, so a loosely specified model output cannot drop or lower one. Two rules apply to outputs:

1. **Patient-keyed outputs** (search results, `PatientScores`, `PatientVectors`, `PatientSet` members, exports) carry each row's patient class as stored. List responses add a top-level `privacy_class`, the strictest among their rows, so a gateway can check a single field.
2. **Other model outputs** (a 2-D projection, summary statistics, any free-form result) take the strictest class of the **input cohort**, which TwinSight supplied and so knows without relying on the model.

A `PatientSet` may reference only existing patients; new patients enter only through generation or import, where classes are assigned. Rule 2 depends on models seeing only their input, which the isolation described in Section 7.7 provides. Direct FHIR reads remain available and are also labeled, since imported and generated resources carry the tag in `meta.tag`.

### 7.5 Self-describing responses and logging

Responses include their privacy class and provenance, so a gateway can filter, redact or block them according to its own rules. TwinSight logs each request (time, route, objects touched, and caller identity where supplied) in a structured form that deployers can forward to their own audit systems.

### 7.6 Risks specific to embeddings and similarity search

| Risk | Recommended deployer policy for real classes |
|---|---|
| Embedding inversion: vectors leak patient attributes | Restrict raw-vector export |
| Membership inference through repeated searches | Rate-limit near-duplicate searches |
| Re-identification of rare cases | Small-count floors; date shifting at import |
| Exposure of neighbours' records | Aggregate-only neighbour views |
| Model memorization of training records | Release review for models trained on real data |

Consent and assent for pediatric data are governed at the source by the data contributor.

### 7.7 Contributed code

Hosted models currently receive their input from the caller. However, they run on Docker's default network, where they can reach the internet and TwinSight's published ports, and all runs share one scratch volume. This iteration of TwinSight will run models without network access and with a per-run scratch directory, so a model sees only the input it is given; this is the basis for labeling outputs by input cohort (Section 7.4). Models will also run with read-only filesystems, resource limits and digest-pinned images. Metric comparisons are declarative and run no contributed code.

### 7.8 Synthetic data

Contributors of `synthetic-learned` data document fidelity, utility and privacy testing in the cohort description; release decisions rest with them and the deployer.


---

## 8. Prototype Plan and Open Questions

### 8.1 Month-30 prototype

The prototype uses TwinSight's own data and does not depend on outside contributors:

- Similarity service with the metric and embedding registries, and automatic embedding of new cohorts.
- Two metrics on a Synthea pediatric cohort: a built-in code-frequency embedding model with cosine, and a topic-model profile with KL divergence (the example in Section 6.1).
- `Cohort` input and the three output types, shown with a down-sampling model and a 2-D projection.
- Serialization service, starting with MEDS.
- Searches saved as cohorts; privacy classes on responses.


### 8.2 Open design questions

| Question | Why it is open |
|---|---|
| Where is cohort membership stored — FHIR tags or TwinSight's database? | The current FHIR tags and Groups are costly to write for saved searches and model outputs; moving them changes how FHIR search, export and statistics scope cohorts |
| Which serialization format, and how are large cohorts passed to models? | MEDS is likely; JSON suits single patients, while large cohorts may need batching or file references |
| What aggregation suits patients with several vectors? | Depends on the embedding models contributors bring |
| Should search embed a query patient on the fly? | Useful for patients outside any cohort; couples search to model execution |
| Do the standard input and output types suffice? | Depends on contributed models and analyses |
| Is a reranking stage needed after vector search? | Adds a stage and latency; only if use shows a need |

### 8.3 Stakeholder input

Requirements were informed by communication with the CHARMeleon team (C6) and published work on patient representation and similarity. Further external consultation is planned before the month-33 refinement.

---

## 9. Risks

| Risk | Mitigation |
|---|---|
| Embedding each new cohort with all registered metrics is costly | Only unembedded patients; asynchronous runs; per-metric status |
| Contributions arrive late or not at all | Prototype runs on TwinSight's own stub models and metrics |
| Embeddings of real data leak information | Privacy classes, access logs and deployer policies (Section 7) |
| FHIR serialization is challenging for messy real-world data | Mapping coverage reported; unmapped codes flagged |

---

## 10. References

- Malkov, Y. A., & Yashunin, D. A. (2018). Efficient and robust approximate nearest neighbor search using hierarchical navigable small world graphs. *IEEE TPAMI*, 42(4), 824–836.
- McDermott, M. B. A., et al. (2026). MEDS — An emerging data standard and ecosystem for health AI research. *NEJM AI*, 3(6).
- McInnes, L., Healy, J., & Melville, J. (2018). UMAP: Uniform manifold approximation and projection for dimension reduction. arXiv:1802.03426.
- Ramsauer, H., et al. (2021). Hopfield networks is all you need. *ICLR 2021*.
- Renc, P., et al. (2024). Zero shot health trajectory prediction using transformer. *npj Digital Medicine*, 7, 256.
- Shokri, R., Stronati, M., Song, C., & Shmatikov, V. (2017). Membership inference attacks against machine learning models. *IEEE Symposium on Security and Privacy*.
- Song, C., & Raghunathan, A. (2020). Information leakage in embedding models. *ACM CCS 2020*.
- Steinberg, E., et al. (2024). MOTOR: A time-to-event foundation model for structured medical records. *ICLR 2024*.
- Walonoski, J., et al. (2018). Synthea: An approach, method, and software mechanism for generating synthetic patients and the synthetic electronic health care record. *JAMIA*, 25(3), 230–238.
- pgvector: Open-source vector similarity search for PostgreSQL. https://github.com/pgvector/pgvector
- LinkML: Linked data modeling language. https://linkml.io
