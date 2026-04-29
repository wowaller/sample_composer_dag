#!/bin/bash
set -e # Exit immediately if a command exits with a non-zero status.

CLUSTER_NAME="test-dataproc-hive4"
PROJECT="binggang-lab"
REGION="us-central1"

echo "Starting recreation of Dataproc cluster: $CLUSTER_NAME"

# 1. Delete the existing cluster
# --quiet: disable interactive prompts
echo "Deleting existing cluster (if any)..."
gcloud dataproc clusters delete "$CLUSTER_NAME" \
    --project "$PROJECT" \
    --region "$REGION" \
    --quiet || echo "Cluster did not exist or delete failed, proceeding to create..."

# 2. Create the new cluster
echo "Creating new cluster..."
gcloud dataproc clusters create "$CLUSTER_NAME" \
    --project "$PROJECT" \
    --region "$REGION" \
    --zone "us-central1-c" \
    --subnet "local-lab-us" \
    --image "projects/cloud-dataproc/global/images/dataproc-3-0-deb12-20250830-034623-rc01" \
    --master-machine-type "n4-standard-4" \
    --master-boot-disk-size 200 \
    --num-workers 2 \
    --worker-machine-type "n4-standard-4" \
    --worker-boot-disk-size 200 \
    --enable-component-gateway \
    --dataproc-metastore "projects/binggang-lab/locations/us-central1/services/service-82d2"
# Parameter explanations:
# --project: The Google Cloud Project ID where the cluster will be created.
# --region: The GCP region (e.g., us-central1) for the cluster.
# --zone: The specific zone (e.g., us-central1-c) within the region.
# --subnet: The VPC subnet to which the cluster nodes will be connected.
# --image: The Dataproc image version (includes OS, Spark, Hadoop versions).
# --master-machine-type: Compute Engine machine type for the master node (n4-standard-4).
# --master-boot-disk-size: Size of the boot disk for the master node in GB.
# --num-workers: The number of worker nodes in the cluster.
# --worker-machine-type: Compute Engine machine type for the worker nodes (n4-standard-4).
# --worker-boot-disk-size: Size of the boot disk for each worker node in GB.
# --enable-component-gateway: Enables secure access to web UIs (like Spark History Server).
# --dataproc-metastore: Links the cluster to an external Dataproc Metastore service.

echo "Cluster recreation complete."
