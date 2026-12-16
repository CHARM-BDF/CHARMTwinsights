#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SYNTHEA_PORT="${SYNTHEA_PORT:-8003}"
HAPI_PORT="${HAPI_PORT:-8080}"
SYNTHEA_BASE_URL="${SYNTHEA_BASE_URL:-http://localhost:${SYNTHEA_PORT}}"
HAPI_BASE_URL="${HAPI_BASE_URL:-http://localhost:${HAPI_PORT}/fhir}"

# shellcheck source=ci/lib.sh
source "$ROOT_DIR/ci/lib.sh"

require_cmd curl
require_cmd jq

wait_for_http "${SYNTHEA_BASE_URL}/health" 180 3
wait_for_http "${HAPI_BASE_URL}/\$meta" 180 3

REQUEST_STATUS=""
REQUEST_BODY=""

request_json() {
  local method="$1"
  local url="$2"
  local payload="$3"
  local raw_response

  raw_response="$(
    curl -sS -w '\n%{http_code}' -X "$method" "$url" \
      -H "Content-Type: application/json" \
      -d "$payload"
  )"

  REQUEST_STATUS="$(echo "$raw_response" | tail -n 1)"
  REQUEST_BODY="$(echo "$raw_response" | sed '$d')"
}

timestamp="$(date +%s)"
cohort_id="ci-external-ingest-${timestamp}"
patient_id="ci-patient-${timestamp}"
obs1_id="ci-obs-1-${timestamp}"
obs2_id="ci-obs-2-${timestamp}"

bundle_one="$(jq -nc \
  --arg patient_id "$patient_id" \
  --arg obs1_id "$obs1_id" \
  '{
    resourceType: "Bundle",
    type: "collection",
    entry: [
      {
        resource: {
          resourceType: "Patient",
          id: $patient_id,
          gender: "male",
          birthDate: "1990-05-15",
          name: [{ family: "CiPatient", given: ["John"] }]
        }
      },
      {
        resource: {
          resourceType: "Observation",
          id: $obs1_id,
          status: "final",
          code: {
            coding: [{
              system: "http://loinc.org",
              code: "29463-7",
              display: "Body Weight"
            }]
          },
          subject: { reference: ("Patient/" + $patient_id) },
          valueQuantity: {
            value: 75,
            unit: "kg",
            system: "http://unitsofmeasure.org",
            code: "kg"
          }
        }
      }
    ]
  }'
)"

bundle_two="$(jq -nc \
  --arg patient_id "$patient_id" \
  --arg obs1_id "$obs1_id" \
  --arg obs2_id "$obs2_id" \
  '{
    resourceType: "Bundle",
    type: "collection",
    entry: [
      {
        resource: {
          resourceType: "Patient",
          id: $patient_id,
          gender: "male",
          birthDate: "1990-05-15",
          name: [{ family: "CiPatient", given: ["John", "Updated"] }],
          address: [{ city: "Portland", state: "OR", postalCode: "97201" }]
        }
      },
      {
        resource: {
          resourceType: "Observation",
          id: $obs1_id,
          status: "final",
          code: {
            coding: [{
              system: "http://loinc.org",
              code: "29463-7",
              display: "Body Weight"
            }]
          },
          subject: { reference: ("Patient/" + $patient_id) },
          valueQuantity: {
            value: 76,
            unit: "kg",
            system: "http://unitsofmeasure.org",
            code: "kg"
          }
        }
      },
      {
        resource: {
          resourceType: "Observation",
          id: $obs2_id,
          status: "final",
          code: {
            coding: [{
              system: "http://loinc.org",
              code: "8867-4",
              display: "Heart rate"
            }]
          },
          subject: { reference: ("Patient/" + $patient_id) },
          valueQuantity: {
            value: 72,
            unit: "beats/minute",
            system: "http://unitsofmeasure.org",
            code: "/min"
          }
        }
      }
    ]
  }'
)"

log "Ingesting initial external FHIR bundle for cohort ${cohort_id}"
request_json "POST" "${SYNTHEA_BASE_URL}/ingest-external-fhir" "$(jq -nc \
  --argjson bundle "$bundle_one" \
  --arg cohort_id "$cohort_id" \
  '{bundle: $bundle, cohort_id: $cohort_id, datatype: "external"}'
)"

if [ "$REQUEST_STATUS" != "200" ]; then
  error "Initial ingestion failed with HTTP ${REQUEST_STATUS}: ${REQUEST_BODY}"
  exit 1
fi

if ! echo "$REQUEST_BODY" | jq -e --arg cohort_id "$cohort_id" '
  .success == true
  and .cohort_id == $cohort_id
  and .datatype == "real-deidentified"
  and (.patient_count | tonumber) >= 1
  and (.patient_ids | type == "array" and length >= 1)
' >/dev/null; then
  error "Initial ingestion response validation failed: ${REQUEST_BODY}"
  exit 1
fi

server_patient_id="$(echo "$REQUEST_BODY" | jq -r '.patient_ids[0] // empty')"
if [ -z "$server_patient_id" ]; then
  error "Expected a non-empty server-assigned patient id, got '${server_patient_id}'"
  exit 1
fi

log "Validating patient and cohort resources in HAPI for ${server_patient_id}"
patient_json="$(curl -fsS "${HAPI_BASE_URL}/Patient/${server_patient_id}")"
if ! echo "$patient_json" | jq -e '
  .resourceType == "Patient"
  and (.id | type == "string" and length > 0)
' >/dev/null; then
  error "HAPI patient validation failed for ${server_patient_id}: ${patient_json}"
  exit 1
fi

if ! echo "$patient_json" | jq -e --arg cohort_id "$cohort_id" '
  any(.meta.tag[]?; .system == "urn:charm:source" and .code == "external")
  and any(.meta.tag[]?; .system == "urn:charm:cohort" and .code == $cohort_id)
' >/dev/null; then
  error "Expected CHARM tags not found on patient ${server_patient_id}"
  exit 1
fi

group_json="$(curl -fsS "${HAPI_BASE_URL}/Group/${cohort_id}")"
if ! echo "$group_json" | jq -e --arg patient_ref "Patient/${server_patient_id}" '
  .resourceType == "Group"
  and any(.member[]?; .entity.reference == $patient_ref)
' >/dev/null; then
  error "Group/${cohort_id} missing expected patient member ${server_patient_id}"
  exit 1
fi

obs_count_before="$(curl -fsS "${HAPI_BASE_URL}/Observation?subject=Patient/${server_patient_id}&_summary=count" | jq -r '.total // 0')"
if ! [[ "$obs_count_before" =~ ^[0-9]+$ ]] || [ "$obs_count_before" -lt 1 ]; then
  error "Invalid initial observation count for ${server_patient_id}: ${obs_count_before}"
  exit 1
fi

log "Re-ingesting updated bundle for ${server_patient_id}"
request_json "POST" "${SYNTHEA_BASE_URL}/ingest-external-fhir" "$(jq -nc \
  --argjson bundle "$bundle_two" \
  --arg cohort_id "$cohort_id" \
  '{bundle: $bundle, cohort_id: $cohort_id, datatype: "external"}'
)"

if [ "$REQUEST_STATUS" != "200" ]; then
  error "Updated ingestion failed with HTTP ${REQUEST_STATUS}: ${REQUEST_BODY}"
  exit 1
fi

patient_duplicate_count="$(curl -fsS "${HAPI_BASE_URL}/Patient?_id=${server_patient_id}&_summary=count" | jq -r '.total // 0')"
if ! [[ "$patient_duplicate_count" =~ ^[0-9]+$ ]] || [ "$patient_duplicate_count" -ne 1 ]; then
  error "Expected exactly one patient after re-ingest, got ${patient_duplicate_count}"
  exit 1
fi

obs_count_after="$(curl -fsS "${HAPI_BASE_URL}/Observation?subject=Patient/${server_patient_id}&_summary=count" | jq -r '.total // 0')"
if ! [[ "$obs_count_after" =~ ^[0-9]+$ ]] || [ "$obs_count_after" -lt 2 ]; then
  error "Expected at least two observations after re-ingest, got ${obs_count_after}"
  exit 1
fi

log "Checking ingestion validation failures"
request_json "POST" "${SYNTHEA_BASE_URL}/ingest-external-fhir" "$(jq -nc \
  --argjson bundle "$bundle_one" \
  --arg cohort_id "$cohort_id" \
  '{bundle: $bundle, cohort_id: $cohort_id, datatype: "invalid-type"}'
)"
if [ "$REQUEST_STATUS" != "400" ]; then
  error "Expected invalid datatype request to fail with HTTP 400, got HTTP ${REQUEST_STATUS}"
  exit 1
fi

log "Ingesting bundle with no datatype (expects real-identifiable default)"
noclass_cohort_id="ci-noclass-ingest-${timestamp}"
# Use a distinct source patient: re-sending bundle_one would dedup onto the
# already-tagged patient (conditional create) and not exercise the default.
noclass_bundle="$(jq -c --arg pid "ci-noclass-patient-${timestamp}" '
  (.entry[] | select(.resource.resourceType == "Patient") | .resource.id) = $pid
  | del(.entry[] | select(.resource.resourceType == "Observation"))
' <<<"$bundle_one")"
request_json "POST" "${SYNTHEA_BASE_URL}/ingest-external-fhir" "$(jq -nc \
  --argjson bundle "$noclass_bundle" \
  --arg cohort_id "$noclass_cohort_id" \
  '{bundle: $bundle, cohort_id: $cohort_id}'
)"
if [ "$REQUEST_STATUS" != "200" ]; then
  error "No-datatype ingestion failed with HTTP ${REQUEST_STATUS}: ${REQUEST_BODY}"
  exit 1
fi
if ! echo "$REQUEST_BODY" | jq -e '
  .success == true
  and .datatype == "real-identifiable"
  and (.patient_ids | type == "array" and length >= 1)
' >/dev/null; then
  error "No-datatype ingestion response validation failed: ${REQUEST_BODY}"
  exit 1
fi
noclass_patient_id="$(echo "$REQUEST_BODY" | jq -r '.patient_ids[0] // empty')"
noclass_patient_json="$(curl -fsS "${HAPI_BASE_URL}/Patient/${noclass_patient_id}")"
if ! echo "$noclass_patient_json" | jq -e '
  any(.meta.tag[]?; .system == "urn:charm:datatype" and .code == "real-identifiable")
' >/dev/null; then
  error "Patient ${noclass_patient_id} missing urn:charm:datatype|real-identifiable tag: ${noclass_patient_json}"
  exit 1
fi

request_json "POST" "${SYNTHEA_BASE_URL}/ingest-external-fhir" "$(jq -nc \
  --argjson bundle "$bundle_one" \
  '{bundle: $bundle, cohort_id: "invalid_cohort_id", datatype: "external"}'
)"
if [ "$REQUEST_STATUS" -lt 400 ]; then
  error "Expected invalid cohort_id request to fail, got HTTP ${REQUEST_STATUS}"
  exit 1
fi

request_json "POST" "${SYNTHEA_BASE_URL}/ingest-external-fhir" '{
  "bundle": {
    "resourceType": "Bundle",
    "type": "collection",
    "entry": []
  },
  "cohort_id": "ci-empty-bundle",
  "datatype": "external"
}'
if [ "$REQUEST_STATUS" -lt 400 ]; then
  error "Expected empty bundle request to fail, got HTTP ${REQUEST_STATUS}"
  exit 1
fi

log "Ingesting DSTU2 Apple HealthKit sample (Sample C)"
dstu2_fixture="$ROOT_DIR/app/synthea_server/test_fixtures/apple_healthkit_dstu2_c.json"
dstu2_cohort_id="ci-apple-dstu2"
# Sample C references Patient/19035 (Salinas, Candace) without a contained
# Patient resource, so the import path must synthesize a stub Patient for it.
dstu2_src_patient_id="19035"

dstu2_bundle="$(jq -c '.' "$dstu2_fixture")"
dstu2_request="$(jq -nc \
  --argjson bundle "$dstu2_bundle" \
  --arg cohort_id "$dstu2_cohort_id" \
  '{bundle: $bundle, cohort_id: $cohort_id, datatype: "external", source_fhir_version: "DSTU2"}'
)"

request_json "POST" "${SYNTHEA_BASE_URL}/ingest-external-fhir" "$dstu2_request"

if [ "$REQUEST_STATUS" != "200" ]; then
  error "DSTU2 ingestion failed with HTTP ${REQUEST_STATUS}: ${REQUEST_BODY}"
  exit 1
fi

if ! echo "$REQUEST_BODY" | jq -e --arg cohort_id "$dstu2_cohort_id" '
  .success == true
  and .cohort_id == $cohort_id
  and .datatype == "real-deidentified"
  and (.patient_count | tonumber) >= 1
  and (.patient_ids | type == "array" and length >= 1)
  and (.unresolved_references | type == "array")
' >/dev/null; then
  error "DSTU2 ingestion response validation failed: ${REQUEST_BODY}"
  exit 1
fi

# Sample C also has an asserter/prescriber Practitioner/23 and Practitioner/24763
# reference with no contained Practitioner resource, so those must surface as
# unresolved references (unlike Patient/19035, which gets a synthesized stub).
if ! echo "$REQUEST_BODY" | jq -e '
  (.unresolved_references | length >= 2)
  and (.unresolved_references | any(.reference == "Practitioner/23"))
  and (.unresolved_references | any(.reference == "Practitioner/24763"))
' >/dev/null; then
  error "DSTU2 ingestion did not report expected dangling Practitioner references: ${REQUEST_BODY}"
  exit 1
fi

log "Confirming stub Patient carries the source-id identifier for ${dstu2_src_patient_id}"
stub_count_before="$(curl -fsS "${HAPI_BASE_URL}/Patient?identifier=urn:charm:apple-healthkit-src-id%7C${dstu2_src_patient_id}&_summary=count" | jq -r '.total // 0')"
if ! [[ "$stub_count_before" =~ ^[0-9]+$ ]] || [ "$stub_count_before" -lt 1 ]; then
  error "Expected a stub Patient with identifier urn:charm:apple-healthkit-src-id|${dstu2_src_patient_id}, got count ${stub_count_before}"
  exit 1
fi

log "Confirming DSTU2 MedicationOrder converted to R4 MedicationRequest"
medrequest_count="$(curl -fsS "${HAPI_BASE_URL}/MedicationRequest?_summary=count" | jq -r '.total // 0')"
if ! [[ "$medrequest_count" =~ ^[0-9]+$ ]] || [ "$medrequest_count" -lt 1 ]; then
  error "Expected at least one MedicationRequest after DSTU2 conversion, got ${medrequest_count}"
  exit 1
fi

log "Re-ingesting identical DSTU2 bundle to confirm idempotency"
request_json "POST" "${SYNTHEA_BASE_URL}/ingest-external-fhir" "$dstu2_request"
if [ "$REQUEST_STATUS" != "200" ]; then
  error "DSTU2 re-ingestion failed with HTTP ${REQUEST_STATUS}: ${REQUEST_BODY}"
  exit 1
fi

stub_count_after="$(curl -fsS "${HAPI_BASE_URL}/Patient?identifier=urn:charm:apple-healthkit-src-id%7C${dstu2_src_patient_id}&_summary=count" | jq -r '.total // 0')"
if [ "$stub_count_before" != "$stub_count_after" ]; then
  error "DSTU2 idempotency check failed: stub Patient count changed from ${stub_count_before} to ${stub_count_after}"
  exit 1
fi
if ! [[ "$stub_count_after" =~ ^[0-9]+$ ]] || [ "$stub_count_after" -ne 1 ]; then
  error "Expected exactly one stub Patient after DSTU2 re-ingest, got ${stub_count_after}"
  exit 1
fi

log "DSTU2 import OK"

log "External FHIR ingestion validation passed for cohort ${cohort_id}"
