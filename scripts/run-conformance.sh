#!/bin/bash
set -e

# Conformance test runner for Rusternetes
# This script handles the full lifecycle of running Kubernetes conformance tests.
#
# Optional overrides (default is Kubernetes v1.37.2):
#   CONFORMANCE_VERSION=v1.37.2 bash scripts/run-conformance.sh
#   CONFORMANCE_IMAGE=registry.k8s.io/conformance:v1.37.2 bash scripts/run-conformance.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

echo "=== Rusternetes Conformance Test Runner ==="
echo ""

# Setup kubeconfig
export KUBECONFIG=~/.kube/rusternetes-config

# Step 1: Kill any running sonobuoy processes
echo "[1/5] Cleaning up old sonobuoy processes..."
pkill -f "sonobuoy run" || true
sleep 2

# Step 2: Delete sonobuoy resources from cluster (ignore errors)
echo "[2/5] Cleaning up sonobuoy resources..."
timeout 30 sonobuoy delete --wait 2>/dev/null || {
    echo "Sonobuoy delete timed out or failed, force cleaning..."
    kubectl delete pods --all -n sonobuoy --force --grace-period=0 2>/dev/null
    kubectl delete jobs --all -n sonobuoy --force --grace-period=0 2>/dev/null
    kubectl delete daemonsets --all -n sonobuoy --force --grace-period=0 2>/dev/null
    kubectl delete services --all -n sonobuoy --force --grace-period=0 2>/dev/null
    timeout 10 kubectl delete namespace sonobuoy --force --grace-period=0 2>/dev/null || true
}
sleep 2

# Step 3: Add required labels to nodes (required for sonobuoy e2e tests)
echo "[3/5] Adding required labels to nodes..."
curl -sk -X PATCH https://localhost:6443/api/v1/nodes/node-1 \
    -H "Content-Type: application/merge-patch+json" \
    -d '{"metadata":{"labels":{"kubernetes.io/os":"linux","kubernetes.io/arch":"amd64","kubernetes.io/hostname":"node-1"}}}' >/dev/null 2>&1 || echo "Warning: Could not label node-1"
curl -sk -X PATCH https://localhost:6443/api/v1/nodes/node-2 \
    -H "Content-Type: application/merge-patch+json" \
    -d '{"metadata":{"labels":{"kubernetes.io/os":"linux","kubernetes.io/arch":"amd64","kubernetes.io/hostname":"node-2"}}}' >/dev/null 2>&1 || echo "Warning: Could not label node-2"

# Step 4: Ensure CoreDNS is running
echo "[4/5] Checking CoreDNS status..."
COREDNS_STATUS=$(curl -sk https://localhost:6443/api/v1/namespaces/kube-system/pods/coredns 2>/dev/null | grep -o '"phase":"[^"]*"' | cut -d'"' -f4 || echo "NotFound")

if [ "$COREDNS_STATUS" != "Running" ]; then
    echo "CoreDNS not running (status: $COREDNS_STATUS), recreating..."
    # Delete if it exists
    curl -sk -X DELETE https://localhost:6443/api/v1/namespaces/kube-system/pods/coredns >/dev/null 2>&1 || true
    sleep 2
    # Recreate via bootstrap script (includes ServiceAccount/token generation)
    ./scripts/bootstrap-cluster.sh
else
    echo "CoreDNS is already running"
fi

# Step 5: Pre-pull required images
# sonobuoy CLI v0.57.4 doesn't have a published container image — use v0.57.3
echo "[5/7] Pre-pulling required container images..."
CONFORMANCE_VERSION="${CONFORMANCE_VERSION:-v1.37.2}"
CONFORMANCE_IMAGE="${CONFORMANCE_IMAGE:-registry.k8s.io/conformance:${CONFORMANCE_VERSION}}"
SONOBUOY_IMAGE_TAG="v0.57.3"
CONTAINER_RUNTIME="${CONTAINER_RUNTIME:-$(command -v podman >/dev/null 2>&1 && echo podman || echo docker)}"
$CONTAINER_RUNTIME pull "docker.io/sonobuoy/sonobuoy:${SONOBUOY_IMAGE_TAG}" 2>/dev/null || true
$CONTAINER_RUNTIME tag "docker.io/sonobuoy/sonobuoy:${SONOBUOY_IMAGE_TAG}" "docker.io/sonobuoy/sonobuoy:v0.57.4" 2>/dev/null || true
$CONTAINER_RUNTIME pull docker.io/sonobuoy/systemd-logs:v0.4 2>/dev/null || true
$CONTAINER_RUNTIME pull "${CONFORMANCE_IMAGE}" 2>/dev/null || true
echo "✓ Images pre-pulled (conformance image: ${CONFORMANCE_IMAGE})"

# Step 6: Run conformance tests (prefer official CNCF hydrophone when installed)
OUTPUT_DIR="${CONFORMANCE_OUTPUT_DIR:-./conformance-results}"
RUNNER="${CONFORMANCE_RUNNER:-$(command -v hydrophone >/dev/null 2>&1 && echo hydrophone || echo sonobuoy)}"

if [ "$RUNNER" == "hydrophone" ]; then
    mkdir -p "$OUTPUT_DIR"
    echo "[6/7] Starting official CNCF Hydrophone conformance tests..."
    echo "Running: hydrophone --kubeconfig $KUBECONFIG --conformance --conformance-image ${CONFORMANCE_IMAGE} -p ${CONFORMANCE_PARALLEL:-1} --output-dir ${OUTPUT_DIR}"
    echo ""
    if hydrophone \
        --kubeconfig "$KUBECONFIG" \
        --conformance \
        --conformance-image "${CONFORMANCE_IMAGE}" \
        -p "${CONFORMANCE_PARALLEL:-1}" \
        --output-dir "${OUTPUT_DIR}"; then
        TEST_RESULT="PASSED"
    else
        TEST_RESULT="FAILED"
    fi

    echo ""
    echo "[7/7] Retrieving test results..."
    echo "Artifacts saved to: ${OUTPUT_DIR}/e2e.log and ${OUTPUT_DIR}/junit_01.xml"
else
    # Accept an optional mode argument (default: certified-conformance)
    SONOBUOY_MODE="${1:-certified-conformance}"
    SONOBUOY_ARGS=(
        run
        --mode="${SONOBUOY_MODE}"
        --kube-conformance-image "${CONFORMANCE_IMAGE}"
        --timeout 86400
        --plugin-env "e2e.E2E_EXTRA_ARGS=--progress-report-url=http://localhost:8099/progress"
        --wait
    )

    echo "[6/7] Starting conformance tests (this will take several minutes)..."
    echo "Running: sonobuoy ${SONOBUOY_ARGS[*]}"
    echo ""

    if sonobuoy "${SONOBUOY_ARGS[@]}" 2>&1 | tee /tmp/sonobuoy-latest.log; then
        TEST_RESULT="PASSED"
    else
        TEST_RESULT="FAILED"
    fi

    # Step 7: Retrieve and display results
    echo ""
    echo "[7/7] Retrieving test results..."
    echo ""

    RESULTS_FILE=$(sonobuoy retrieve 2>/dev/null || echo "")
    if [ -n "$RESULTS_FILE" ]; then
        echo "Results saved to: $RESULTS_FILE"
        echo ""
        echo "=== Test Summary ==="
        sonobuoy results "$RESULTS_FILE" 2>/dev/null || echo "Could not parse results"
        echo ""
        echo "=== Detailed Results ==="
        sonobuoy results "$RESULTS_FILE" --mode=detailed 2>/dev/null || echo "Could not get detailed results"
    else
        echo "WARNING: Could not retrieve results file"
    fi
    echo "Full log saved to: /tmp/sonobuoy-latest.log"
fi

echo ""
echo "=== Conformance Test Complete ==="
echo "Overall Status: $TEST_RESULT"
echo ""

if [ "$TEST_RESULT" == "FAILED" ]; then
    exit 1
fi
