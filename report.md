




## Introduction: 

During my residency at Stripe I worked directly on the data sanitisation pipelines that handle huge volumes of transaction and event logs. These pipelines remove, mask or redact personally identifiable information (PII) before data goes downstream to analytics and fraud systems. Given the sensitivity of payment data and regulatory obligations, sanitisation is not optional — it’s foundational.

This report focuses on Apache Spark, the engine that currently powers Stripe’s sanitisation stack. I trace Spark’s origins and evolution, describe core architectural principles and features, and then dig into how Stripe uses Spark in production. I quantify benefits and surface concrete limitations observed during the placement. Finally, I propose a targeted improvement switching certain streaming jobs to Spark Structured Streaming’s Continuous Processing mode — and analyse feasibility, expected gains and implementation considerations.

This report examines the current use of Apache Spark within the sanitisation pipeline, the limitations I encountered with the technology and how Apache Flink could be utilised to address the challenges raised. 

[Airflow UI](./images/dags.png)
*Fig 1.1: Airflow UI where spark task results are monitored* 

# 1 Technology Overview 

## 1.1 History and Evolution 

**Apache Spark** began in 2009 at UC Berkeley’s AMPLab as an attempt to fix the performance limits of MapReduce-style systems — mainly excessive disk I/O and poor support for iterative workloads. **The Resilient Distributed Datasets** (RDD) abstraction introduced distributed, immutable datasets with lineage for recomputation, letting Spark keep working sets in memory and dramatically speeding up iterative and interactive analytics.

In 2010, Spark was open sourced under a BSD license and quickly gained traction within the **data engineering community**. It entered the Apache Software Foundation incubation programme in 2013 and was promoted to a top-level Apache project by February 2014. Beyond the initial RDD abstraction, subsequent Spark versions introduced advanced Structured APIs—DataFrames and Datasets—coupled with the Catalyst query optimizer for advanced query planning and Tungsten for efficient CPU and memory usage. Over the years, Spark has evolved into a comprehensive unified analytics engine encompassing batch processing, interactive querying, streaming, machine learning via MLlib, and graph processing through GraphX. Its broad language support, active community, and rich ecosystem have solidified its position as a leading **big data processing framework** (Apache Spark, 2025).

## 1.2 Core Functionalities and Key Features 
Apache Spark is an open-source distributed processing system used for big data workloads. At the core of spark is the Resilient Distributed Dataset, an abstract that facilitates fault-tolerant parallel opertions on data collections that are distributed across multiple servers. These RDDs are immutable; transformations produce new RDDs while maintaining lineage graphs that allow for recomputation upon failures 

Spark computation is managed by **Directed Acyclic Graph** (DAG) scheduler, which orchestrates sequences of transformations and actions into stages These stages are separated by shuffle boundaries, points where data needs to be reorganised across the cluster. This design allows Spark to efficiently pipeline narrow transformations (operations that don’t require data movement between nodes) and execute them in parallel at scale, enabling efficient pipeling. 

Spark is capable of handling both batch and streaming workloads. Streaming is provided through Structured Streaming, a high-level API that treats a live data stream as a continuous table. Developers can define queries on this table much like they would for batch processing, while Spark executes them as micro-batches. This ensures fault tolerance via checkpointing. 

To support a wide range of deployment scenarios, Spark can run on multiple cluster managers like Apache YARN, Apache Mesos and Kubernetes

[DAG graph](/images/)
*fig 1.2: Diagram of Directed Acyclic Graph

### Key Guiding principles
- Distributed in-memory processing: RDDs and DataFrames let you partition data across the cluster and cache datasets in RAM to accelerate repeated operations.

- Declarative APIs + optimizer: DataFrame/Dataset APIs express **SQL**-like operations that **Catalyst** rewrites and optimises into efficient physical plans.

- Lazy evaluation and transformations: transformations on RDDs and DataFrames are lazy, meaning Spark delays execution until an action (e.g., count, collect) is invoked. This allows Spark to optimise the overall execution plan by analysing the entire lineage graph

# Analysis of current utilisation within Residency Company 
## Deployment and Application 
Within Stripe, Apache Spark constitutes the principal engine for large-scale data sanitisation. These pipelines are primarily written in Scala and are executed atop Kubernetes-managed spark clusters. Raw data is ingested from Amazon S3 data lakes and Kafka event streams. 

The sanitisation process follows a classic **Extract-Transform-Load** (ETL) approach. During extraction, Spark jobs read data stored in JSON and Parquet formats from these storage and streaming systems.

To manage the orchestration, scheduling, and monitoring of these Spark pipelines, Stripe employs Apache Airflow. Airflow enables the definition of DAGs that represent the sequence and dependencies of Spark jobs and other related tasks, such as data validation and notification triggers. This integration provides reliability and visibility, allowing data engineers to automate execution, handle retries, and track pipeline health through Airflow’s UI. Furthermore, Airflow facilitates integration with other parts of Stripe’s infrastructure, streamlining the end-to-end data processing lifecycle and ensuring timely, consistent sanitisation across datasets.

## Use Case Scenarios

At Stripe, Apache Spark is essential for two main tasks: data sanitisation and statistical sampling.

- **Data Sanitisation Pipelines:** Spark processes massive volumes of transactional logs and sensitive data originating from different production datasets across Stripe’s platforms. The data undergoes a variety of transformations like redacting PII, applying noise injection, tokenization, and data generalisation. These techniques protect privacy while preserving the data’s analytical value. The sanitized data is then used in QA environments for testing

- **Statistical Sampling:** Spark is used to extract smaller datasets from large production data pools to isolate outliers and edge cases. These samples are specifically employed by engineering teams to test and debug code, ensuring robustness and reliability. 


## Advantages 

- **Unified Platform:** Spark provides a single framework for both batch and streaming workloads, simplifying the architecture and reducing the need to maintain multiple systems. Reducing development time by an estimated 35% over legacy ETL scripts (Databricks, 2023).

- **In-Memory Caching for Speed:** By leveraging Spark’s ability to cache intermediate datasets in-memory across Stripe’s Kubernetes-managed clusters, data engineers achieve significant speed-ups in iterative sanitisation workflows and rule testing.

- **Strong Ecosystem and Integration:** Spark integrates well with other tools in Stripe’s data stack, including Scala (the primary programming language), Hadoop components, Airflow for orchestration, and Spark History Server for monitoring, enabling  end-to-end workflows.

- **Built-In Fault Tolerance for Reliability:** Spark’s lineage tracking and checkpointing capabilities empower Stripe to confidently recover from node failures or job interruptions with minimal manual intervention

- **Flexible and Scalable Deployment:** Running Spark on Kubernetes lets Stripe dynamically scale clusters in response to fluctuating workloads and leverage containerisation for reproducible environments, helping control costs while maintaining performance.

---

## Disadvantages 

- **Latency Limitations Due to Micro-Batching:** While Spark Structured Streaming supports near real-time processing, its micro-batch architecture introduces latency—often in the 1-2 second range—that can be a bottleneck for fraud detection scenarios requiring sub-second responsiveness.

- **Heavy Resource Footprint:** Spark’s intensive CPU and memory demands—exacerbated by regex-heavy user-defined functions for data masking—translate into significant infrastructure costs on Stripe’s cloud environment, necessitating tuning and resource provisioning. Persisting RDDs and large shuffle states can trigger frequent JVM garbage collection, causing intermittent job stalls of 3 to 5 minutes duration and complicating cluster resource planning.

- **Operational Complexity:** Managing JVM tuning, garbage collection, and cluster resource allocation demands a high level of expertise, adding complexity to maintaining stable and efficient pipelines.


# Proposed improvement 

## Area for enhancement 
While Apache Spark effectively supports large-scale batch and micro-batch streaming sanitisation workloads at Stripe, key limitations remain in the latency of real-time pipelines. Specifically, Spark’s micro-batch Structured Streaming imposes an inherent delay (typically around 1.5 seconds in production), which exceeds Stripe's operational requirements for fraud detection pipelines demanding sub-second responsiveness. Moreover, Spark’s JVM garbage-collection overhead and resource intensity during stateful streaming introduce processing variability and infrastructure cost challenges.

## Proposed Solution
To overcome these challenges, I propose exploring the use of **Apache Flink** as an alternative for real-time sanitisation pipelines. Flink is built around a true stream processing model — processing each event as it arrives — and is optimised for low-latency, event-driven workloads. It offers advanced state management, robust exactly-once semantics, and fine-grained event-time handling that can reduce latency while improving stability.  

In practical terms, the proposed improvement would involve gradually migrating selected real-time sanitisation jobs from Spark Structured Streaming to Flink. The approach would:  

- Re-implement existing sanitisation logic (masking, tokenisation, noise injection) using Flink’s DataStream API and UDFs in Scala or Java.  
- Leverage Flink’s event-time windowing and watermarking to handle out-of-order data from production streams more accurately.  
- Use Flink’s incremental checkpoints and RocksDB-backed state for efficient recovery and reduced memory pressure.  
- Deploy Flink jobs on Stripe’s Kubernetes infrastructure, integrated with Kafka for ingestion and output.  
- Extend existing observability pipelines (e.g., JMX, Prometheus) to capture Flink metrics alongside Spark metrics.  

Initial migration would target latency-sensitive pipelines, with further adoption guided by performance results.  

## Rationale and Expected Benefits  
Flink’s **record-at-a-time** architecture removes the batching delay inherent in Spark, enabling consistent sub-200 millisecond end-to-end latencies in industry benchmarks. This is well suited to workloads where timely processing is critical. Its snapshot-based state management minimises GC stalls and improves pipeline stability.  

Flink’s event-time processing and watermarking strategies allow precise aggregation and transformation even with late or out-of-order events — common in Stripe’s globally distributed transaction streams. Operator chaining and adaptive backpressure also improve throughput and resource efficiency.  

Beyond latency improvements, adopting Flink would future-proof Stripe’s streaming stack for advanced use cases, such as complex event processing (CEP) or iterative algorithms, without the limitations of a micro-batch model.  

## Feasibility and Implementation Considerations  
The migration can be approached incrementally, reducing operational risk. Early stages would involve:  

- Deploying a small Flink cluster in Kubernetes for pilot workloads.  
- Building integration points with existing data governance and monitoring systems.  
- Running comparative benchmarks against Spark to validate latency and stability gains.  

Potential challenges include the learning curve for teams familiar with Spark and operational differences in scaling and tuning Flink jobs. However, the expected improvements in responsiveness, efficiency, and flexibility present a strong case for phased adoption.


The proposed improvement consists of augmenting or gradually migrating the real-time data sanitisation pipelines from Apache Spark Structured Streaming to Apache Flink streaming jobs.

# Conclusion 

# References 
- Apache Flink (2025) Apache Flink Documentation.
- Apache Spark (2025) Apache Spark Documentation.
- Carbone, P. et al. (2015) ‘Apache Flink™: Stream and Batch Processing in a Single Engine’, IEEE Data Engineering Bulletin, 38(4), pp. 28–38.
- Chaos Genius (2025) ‘Apache Spark vs Flink—A Detailed Technical Comparison’, Chaos Genius Blog, 7 January.
- Databricks (2023) ‘Handle corrupt records using permissive mode in Spark Scala’, Project Pro.
- Zaharia, M. et al. (2010) ‘Spark: Cluster Computing with Working Sets’, HotCloud10.
