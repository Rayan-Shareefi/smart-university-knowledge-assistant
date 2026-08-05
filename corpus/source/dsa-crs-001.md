---
doc_id: DSA-CRS-001
version: v1.4
title: Data Science and AI Course Descriptions
department: Department of Data Science and Artificial Intelligence
author_unit: Curriculum Committee
doc_type: course_description
language: en
effective_date: 2024-09-01
review_date: 2027-09-01
render_as: docx
---

# Data Science and AI Course Descriptions

Document DSA-CRS-001, version v1.4, holds the approved descriptions of the six catalogue courses of the Department of Data Science and Artificial Intelligence that appear in study plan DSA-PLN-001. Each of the six courses carries 3 credit hours, so the block described here is worth 18 credit hours in total.

## Summary table

| Code | Title | Credit Hours | Prerequisites |
|---|---|---|---|
| DSA 201 | Introduction to Data Science | 3 | CSC 113 |
| DSA 311 | Machine Learning | 3 | DSA 201, STAT 324 |
| DSA 321 | Deep Learning | 3 | DSA 311 |
| DSA 331 | Big Data Engineering | 3 | DSA 232 |
| DSA 341 | Natural Language Processing | 3 | DSA 311 |
| DSA 351 | Data Visualization | 3 | DSA 211 |

## Course descriptions

### DSA 201 Introduction to Data Science

**Credit hours:** 3 | **Prerequisites:** CSC 113

Establishes the vocabulary and the working habits of the discipline. Students follow a complete analysis cycle: framing a question, acquiring data from files, databases and web interfaces, cleaning and reshaping it, summarising it numerically and graphically, and reporting findings honestly. The course introduces reproducible notebooks, sampling and bias, elementary hypothesis testing, and the ethical duties that attach to personal data. Coursework uses open Saudi public sector datasets throughout.

- Frame an answerable question and identify the data needed to address it.
- Acquire, clean and reshape a messy dataset into an analysis ready table.
- Summarise a dataset with appropriate numerical and graphical methods.
- Produce a reproducible notebook that another student can rerun unchanged.

### DSA 311 Machine Learning

**Credit hours:** 3 | **Prerequisites:** DSA 201, STAT 324

Covers supervised and unsupervised learning from first principles. Topics include linear and logistic regression, regularisation, decision trees and ensembles, support vector machines, naive Bayes, k means and hierarchical clustering, and dimensionality reduction. Strong emphasis falls on honest evaluation: train, validation and test discipline, cross validation, class imbalance, and the choice of metric to match the decision being supported. Students implement selected algorithms before using a standard library.

- Select a learning algorithm suited to a stated prediction problem.
- Implement core supervised algorithms without relying on a library.
- Design an evaluation protocol that avoids optimistic bias.
- Diagnose underfitting and overfitting and correct the model accordingly.

### DSA 321 Deep Learning

**Credit hours:** 3 | **Prerequisites:** DSA 311

Builds neural network practice on the foundation laid in DSA 311. Students study the multilayer perceptron, backpropagation, activation and loss functions, optimisers, batch normalisation, dropout and other regularisers, convolutional networks for images, recurrent networks for sequences, and the attention mechanism behind transformer architectures. Practical sessions cover transfer learning, hyperparameter search and training on accelerated hardware, with an emphasis on reproducible experiment logging.

- Explain forward and backward passes for a multilayer network.
- Train a convolutional network and report its generalisation performance.
- Apply transfer learning to a task with limited labelled data.
- Tune hyperparameters systematically and record each experiment.

### DSA 331 Big Data Engineering

**Credit hours:** 3 | **Prerequisites:** DSA 232

Concerns the movement and processing of data at a volume that defeats a single machine. Topics include distributed file systems, partitioning and shuffling, the MapReduce model, modern cluster engines, columnar storage formats, streaming ingestion, batch and streaming pipeline design, orchestration, and data quality checks. The course also treats cost, partition skew and the operational discipline needed to keep a scheduled pipeline healthy in production.

- Design a partitioning scheme for a large distributed dataset.
- Implement a batch pipeline on a cluster processing engine.
- Build a streaming ingestion path with defined delivery guarantees.
- Instrument a pipeline with data quality and freshness checks.

### DSA 341 Natural Language Processing

**Credit hours:** 3 | **Prerequisites:** DSA 311

Applies statistical and neural methods to human language, with recurring attention to Arabic. Topics include tokenisation and normalisation, morphological analysis, part of speech tagging, named entity recognition, distributional and contextual embeddings, language modelling, sequence to sequence translation, and the fine tuning of pretrained transformer models. The course examines evaluation practice for generation tasks and the biases carried by large text corpora.

- Build a preprocessing pipeline for Arabic and English text.
- Train and evaluate a sequence labelling model on annotated text.
- Fine tune a pretrained language model for a downstream task.
- Critique automatic evaluation metrics for text generation.

### DSA 351 Data Visualization

**Credit hours:** 3 | **Prerequisites:** DSA 211

Treats visualisation as a form of reasoning rather than decoration. Students study visual encoding channels and their relative accuracy, colour theory and accessibility, chart selection for distributions, comparisons, relationships and time series, small multiples, interaction patterns such as filtering and linked brushing, and the layout of dashboards. The course reviews common distortions and requires each student to redesign a misleading published chart.

- Match a visual encoding channel to the type of variable shown.
- Build an interactive dashboard from a multivariable dataset.
- Choose accessible colour schemes for categorical and sequential data.
- Identify and correct distortions in a published visualisation.
