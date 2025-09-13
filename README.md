# Universal Control Plane for Real-Time Odds Processing

This repository contains the GitOps-managed infrastructure and application definitions for our sports betting odds platform. It uses a combination of Flux and Crossplane to create a Universal Control Plane on AWS, managing everything from EKS clusters and Kafka topics to the deployment of Spark jobs.

## High-Level Architecture

The core of this system is a GitOps loop managed by Flux and Crossplane. All infrastructure and application configuration is defined as code in this repository. Flux watches the `main` branch and applies the desired state to the `infra-ops` Kubernetes cluster. Crossplane extends this by provisioning and managing external cloud resources (like EKS, MSK, RDS) based on Kubernetes-native YAML manifests.

```mermaid
graph TD
    A[Developer] -- git push --> B(GitHub Repo);
    B -- Watches --> C{Flux};
    subgraph infra-ops EKS Cluster
        C -- Applies Manifests --> D{Crossplane};
        C -- Deploys --> E[Applications];
    end
    D -- Provisions & Manages --> F[AWS Resources: EKS, MSK, RDS, etc.];
```

## Getting Started: Bootstrapping the System

This guide will set up the foundational `infra-ops` EKS cluster and deploy Flux to it. Once bootstrapped, Flux will read from this repository to provision the rest of the cloud infrastructure and applications.

### Prerequisites

1.  **AWS CLI:** Ensure it's installed and configured with credentials that have sufficient permissions to create the required resources.
    ```bash
    aws configure
    aws sts get-caller-identity # Verify your identity
    ```
2.  **Flux CLI:** [Installation Guide](https://fluxcd.io/flux/installation/)
    ```bash
    # Install and then run pre-flight checks
    flux check --pre
    ```
3.  **Terraform:** Required to run the initial infrastructure script.
4.  **kubectl:** Required for interacting with the cluster.

### Bootstrap Steps

The `bootstrap.sh` script automates the following manual steps:

1.  **Run Terraform:** Provision the `infra-ops` EKS cluster using Terraform.
    ```bash
    # Ensure you are in the directory with main.tf
    terraform init
    terraform apply
    ```
2.  **Run the Bootstrap Script:** This script will configure `kubeconfig`, install Flux, and point it to this repository.
    ```bash
    ./bootstrap.sh
    ```
3.  **Verify Flux:** You can watch Flux reconcile the repository with the cluster state. Once all kustomizations show `Ready: True`, the system has been fully provisioned.
    ```bash
    flux get kustomizations --watch
    ```

## System Design & Core Concepts

### The Universal Control Plane

This setup uses a combination of GitOps tooling (Flux and Crossplane) to create a universal control plane. A single source of truth (this repo) is watched by the Flux and Crossplane operators to create cloud resources, configure them, and manage the deployment of workloads onto them.

Once bootstrap is complete and Flux is deployed onto `infra-ops`, it will create the rest of the stack in a specified order to avoid race conditions. This order is specified by `dependsOn` clauses in the `kustomization` resources in the `clusters/infra-ops/` folder.

Any cloud resources (Kafka clusters, EKS clusters, VPCs, Redis, Postgres instances) are deployed via Crossplane. The configuration for these is located in the `crossplane/` folder.

### Data Flow: The Odds Update Path

This diagram illustrates the end-to-end flow of data from third-party vendors to our external consumers.

```mermaid
graph TD
    subgraph Vendor AWS Account
        A[Vendor Kafka]
    end

    subgraph Our AWS Account
        A -- "PrivateLink + MSK Connect" --> B(Core MSK Cluster);
        B -- "raw.events.*" --> C(Odds Compute Services);
        D[Postgres RDS] -- Reference Data --> C;
        E[Redis ElastiCache] -- Cached State --> C;
        C -- "odds.updates.internal.*" --> B;
        B -- Replication --> F(Edge MSK Cluster);
        F -- "odds.updates.public.*" --> G[External Consumers];
        B -- S3 Sink --> H(S3 Bronze Layer);
    end

    subgraph Analytics
        H -- Spark Job --> I(S3 Silver Layer);
        I -- BigLake --> J(BigQuery);
    end
```

**1. Vendor Kafka → Core Kafka**
The third-party sports data provider hosts their own Kafka cluster. We consume their topics privately through AWS PrivateLink. An MSK Connect (MirrorSourceConnector) replicator reads from the vendor’s `vendor.raw.events.{league}` topics and writes into our Core MSK cluster as `raw.events.{league}`.
-   **Authentication:** Replication uses SASL/SCRAM or mTLS, with vendor-provided per-topic ACLs.
-   **Normalization:** Lightweight Single Message Transforms (SMTs) enforce canonical keying (`game_id`) and inject required headers (`league`, `game_id`, `event_id`).
-   **Schema Enforcement:** All records flow through AWS Glue Schema Registry, which enforces `BACKWARD` or `FULL` compatibility on `raw.events.*`.
-   **Dead-Letter Queue (DLQ):** Malformed records are routed to `raw.events.dlq` to prevent backpressure.

**2. Core Kafka → Odds Compute**
Odds compute services (in the `compute` cluster) consume from `raw.events.*`. Each service enriches events using Postgres (reference data) and Redis (cached state) to compute the odds update.
-   **Postgres (RDS):** Provides reference/configuration data (e.g., team rosters).
-   **Redis (ElastiCache):** Caches hot state for fast lookups to keep per-event latency low (<5s P99).

**3. Odds Compute → Core Kafka**
The odds processor publishes computed odds updates into internal Core Kafka topics (`odds.updates.internal.{league}`).

**4. Core Kafka → Edge Kafka**
A replication process (MirrorMaker 2) continuously reads from `odds.updates.internal.*` and writes into Edge Kafka as `odds.updates.public.*`.
-   **Sanitization:** Internal-only fields are stripped.
-   **Schema Enforcement:** Public schemas are validated against the registry.
-   **DLQ:** Records failing validation are routed to `odds.updates.public.dlq`.

**5. Edge Kafka → External Consumers**
External partners subscribe to `odds.updates.public.*` topics on Edge Kafka over private networking to consume real-time odds updates reliably without touching our core systems.

### Analytics Pipeline
All odds updates from Core Kafka (`odds.updates.internal.*`) are written to an S3 "Bronze" layer using a Kafka Connect S3 Sink, creating partitioned Parquet files.

A scheduled Spark job (running via the Spark Operator in the `analytics` cluster) processes the Bronze data into a "Silver" layer, where records are deduplicated, schemas are normalized, and files are compacted. The source code for this job can be found in the `silver-curation/` folder.

We expose the Silver layer to BigQuery using BigLake, enabling analysts to query the data directly in S3 using SQL.

## Operational Guide

### CI/CD

Application deployment follows a GitOps-native CI/CD process:
1.  A developer merges code to the `main` branch of an application repository.
2.  AWS CodeBuild (configured via `cloudspec.yaml`) triggers to run tests, build a container image, and push it to Amazon ECR.
3.  A Flux `ImageUpdateAutomation` resource in this repository detects the new image tag in ECR.
4.  Flux automatically commits a change back to this repository, updating the image tag in the relevant `HelmRelease` manifest.
5.  Flux reconciles this change on the cluster, triggering a rolling deployment of the new application version.

**Tagging Strategy**
-   **Test Deployments:** Images are tagged with a Unix timestamp (e.g., `1677612345`).
-   **Production Deployments:** Images use semantic versioning (e.g., `v1.2.0`).

This strategy allows test and prod images to coexist in the same ECR repository, as Flux is configured to only track one tagging pattern per environment.

### Observability & Alerting
We run a central Grafana instance in the `infra-ops` cluster. All clusters run Prometheus for metrics and Loki for logs. Managed Kafka (MSK) is monitored via CloudWatch. Central Grafana connects to all of these as data sources for unified dashboards.

A central Alertmanager instance is deployed to `infra-ops`. It is configured to push alerts defined in Prometheus and CloudWatch to a `#monitoring` Slack channel, with varying levels of severity (warning, critical, page).

## Architectural Decisions

### Why EKS for Kubernetes?
Amazon EKS integrates seamlessly with the IAM roles and permissions required for the stack. As a managed distribution, it handles the Kubernetes control plane, provides out-of-the-box storage integrations (EBS), and simplifies cluster management.

### Machine Type for EKS Clusters
-   **Type:** `m6i.xlarge` (4 vCPU / 16 GiB RAM)
-   **Why:** This is a strong general-purpose baseline for our mixed workloads.
    -   **Odds Compute (Stateless):** The 4 vCPU maps well to multiple consumer threads per pod, and 16 GiB of RAM provides headroom for serialization buffers and caches.
    -   **Analytics (Spark):** Executors sized around 1–2 vCPU / 4–8 GiB fit neatly onto these nodes, enabling good parallelism without resource fragmentation.

### Node High Availability
Node groups are configured with a minimum of 3 nodes, distributed across multiple AWS Availability Zones (AZs) for high availability.

### Pod Autoscaling for Odds Compute
We use the **KEDA** (Kubernetes Event-driven Autoscaling) operator to scale the `odds-compute` service.
-   **Why:** KEDA directly monitors Kafka consumer lag, which is the most accurate metric for scaling our consumer applications. This is more direct and reliable than inferring lag from CPU or memory usage and requires no complex Prometheus Adapter configuration.
