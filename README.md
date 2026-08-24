# Automated Event Detection (AED)

A fully automated, **non-parametric, multiple change point detection** algorithm for
massive streaming data, with a reference implementation on AWS using
**Amazon Kinesis Data Streams → AWS Lambda → Amazon DynamoDB → Amazon SNS**.

This repository accompanies the AWS Big Data Blog post
[*Detect change points in your event data stream using Amazon Kinesis Data Streams, Amazon DynamoDB and AWS Lambda*](https://aws.amazon.com/blogs/big-data/detect-change-points-in-your-event-data-stream-using-amazon-kinesis-data-streams-amazon-dynamodb-and-aws-lambda/).

![AED demo on a synthetic series](docs/aed_demo.png)

---

## What is AED?

Many streaming applications must detect each change **as soon as possible after it
occurs** while continuing to monitor the stream. AED targets *sudden shifts to a new
level* (regime changes) — not point anomalies, and not slow data drift.

AED is:

- **Unsupervised & automatic** — no training data required.
- **Non-parametric / distribution-free** — no Gaussian (or other) assumption about the
  data-generating process.
- **Streaming & sequential** — operates point-by-point with computational complexity
  **linear** in the number of points processed up to a reset.
- **Statistically rigorous** — built on Null Hypothesis Significance Testing, extended
  to also require *practical* significance.

### The Modified Practical Pettitt (MPP) test

The core of AED is the **MPP test**, a variant of the classical **Pettitt test** for
detecting a single change point in data of unknown distribution. Plain Pettitt (an NHST
procedure) can flag a change that is statistically significant yet practically trivial
(e.g. a 0.001 °C blip in an IoT sensor). The MPP test folds a **practical significance
threshold** into the decision statistic, so AED only reports events that are *both*
statistically and practically significant.

AED runs the MPP test sequentially. When an event is detected at time `tᵢ`, all prior
data is discarded and AED resets, resuming from the `(tᵢ + 1)`-th point. This repeats
until the stream ends. The decision statistic is computed **recursively**, giving the
linear complexity.

### Detect-before-decide

AED first **detects** that something changed (the *detection point*), then works
backwards to **decide** when the change most likely occurred (the *change point*). In
the demo plot, blue ▲ marks the true change and red ▼ marks the detection; the blue
marker always precedes the red one.

### Output

AED returns a list of change points, each with:

- **time of occurrence** (index / timestamp),
- **p-value** (statistical significance),
- **magnitude** of the offset (practical significance).

---

## Repository layout

```
.
├── src/
│   └── amazon_aed.py                  # Core AED algorithm (streaming MPP test)
├── clients/
│   ├── time_series_client.py          # Generates a series, streams it to Kinesis
│   └── time_series_validation_client.py  # Also runs AED locally + annotated plot
├── lambda/
│   ├── amazon_aed.py                  # Algorithm copy packaged for Lambda
│   ├── events_recorder.py             # Kinesis → DynamoDB (events table)
│   ├── event_detection.py             # DynamoDB stream → AED → DynamoDB + SNS
│   └── events_iterator.py             # Paginated DynamoDB time-series iterator
├── cloudformation/
│   └── AED.yaml                       # Full infrastructure stack
├── examples/
│   └── local_demo.py                  # Pure-local demo (no AWS needed)
├── tests/
│   └── test_events_iterator.py        # moto-based test for the iterator
├── docs/
│   └── aed_demo.png                   # Demo output image
├── requirements.txt
└── LICENSE                            # Apache 2.0
```

---

## Quickstart (local, no AWS)

Run the self-contained demo. It generates a synthetic series with known regime shifts,
runs the streaming MPP test, prints the detected change points, and saves an annotated
plot.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python examples/local_demo.py --no-show --output docs/aed_demo.png
```

Example output:

```
Generated series with 330 points; true regime shifts near indices [100, 140, 170, 250, 300]

Change points detected:
Time_changed  Time_detected   Magnitude      p_value
         100            113        3.961     0.000e+00
         137            145        4.704    8.950e-296
         170            182      -10.921    1.237e-107
         249            256      -10.243     0.000e+00
         300            309       24.643     0.000e+00
```

### Use AED in your own code

```python
import numpy as np
from src.amazon_aed import AmazonAED

aed = AmazonAED()
aed.streamingMPP(
    your_series,                 # 2D array-like, shape (n, 1)
    startup=5,                   # samples in the initialization stage
    alpha_level=0.01,            # statistical significance level
    change_difference_window=5,  # points around the change used for magnitude
    practical_significance_threshold=0,  # ignore changes smaller than this
)

print(aed.change_points)      # indices where changes most likely occurred
print(aed.detection_points)   # indices where AED detected them
print(aed.magnitudes)         # offset magnitude of each change
print(aed.p_value_change_points)
```

> **Note on input shape:** the recursive statistic indexes the difference of two samples
> and expects a **2D** series of shape `(n, 1)` (as produced by `np.vstack`). Wrap a 1D
> array with `x.reshape(-1, 1)` before calling `streamingMPP`.

---

## Configuration parameters

| Flag | Long flag | Default | Meaning |
|------|-----------|---------|---------|
| `-a` | `--alpha` | `0.01` | Alpha level — the smallest change to identify (statistical significance). |
| `-w` | `--window` | `5` | Change difference window — points around the change used to estimate magnitude. |
| `-x` | `--startup` | `5` | Number of samples in the AED initialization stage. |
| `-p` | `--practicalthreshold` | `0` | Practical significance threshold — smaller changes are ignored. |

---

## AWS deployment

The reference architecture streams events through Kinesis, records them in DynamoDB,
and runs AED in Lambda on each new record, persisting change points and notifying via
SNS.

```
Device/client ──► Kinesis Data Stream ──► Lambda (events_recorder)
                                              │
                                              ▼
                                        DynamoDB: aed_stream_data
                                              │ (DynamoDB stream)
                                              ▼
                                        Lambda (event_detection)
                                          ├─► DynamoDB: aed_change_points
                                          └─► SNS: change-point notification
```

### 1. Launch the infrastructure

Deploy `cloudformation/AED.yaml` (CloudFormation). It provisions:

- a **Kinesis data stream**,
- two **Lambda functions** (`events_recorder`, `event_detection`) with IAM roles,
- two **DynamoDB tables** (`aed_stream_data`, `aed_change_points`),
- an **SNS topic** + email subscription for notifications.

Parameters let you set the resource names and the AED parameters (startup, alpha,
change difference window, practical significance threshold). Confirm the SNS
subscription email to receive notifications.

### 2. Generate data

```bash
pip install -r requirements.txt

# Stream a synthetic series to Kinesis
python clients/time_series_client.py -r us-east-1 -s aed_events_data_stream

# Same, but also run AED locally and show an annotated plot
python clients/time_series_validation_client.py -r us-east-1 -s aed_events_data_stream
```

The validation client annotates the generated series with blue ▲ where a change was
created and red ▼ where AED detected it; a turquoise ● marks where generation restarted.

### 3. Inspect results

- `aed_stream_data` — every event in the stream.
- `aed_change_points` — each detected change point with timestamp, data point,
  magnitude, and p-value.

### 4. Clean up

Delete the CloudFormation stack to avoid ongoing charges (the stack costs roughly
$0.02/hour depending on data volume).

---

## How the Lambda detection works

For each incoming record, the `event_detection` function:

1. Reads the last recorded change point (stored in SSM Parameter Store).
2. Retrieves all events since that change point from the events table as a time series.
3. Runs `streamingMPP` over that series.

If a new change point is found, it writes the change point to the change-points table
and publishes an SNS message with the details. As the gap between change points grows,
more data must be re-read; for very long regimes you may wish to insert an artificial
set point periodically to bound the reprocessing window.

---

## Running the tests

The iterator test uses [`moto`](https://github.com/getmoto/moto) to mock DynamoDB:

```bash
pip install -r requirements.txt
PYTHONPATH=lambda pytest tests/
```

---

## Use cases

Change point detection applies across genomics, marketing, and finance, and anywhere a
sudden regime shift warrants automated action or human review:

- equipment monitoring & malfunction detection,
- cyber-attack detection,
- stock-market movement,
- power-grid & outage monitoring,
- operational variation in manufacturing,
- public-health outbreak onset.

A natural extension is to add **trend detection** (gradual change) via non-parametric
tests such as **Mann–Kendall**, complementing AED's sudden-shift detection.

---

## References

1. H. V. Poor and O. Hadjiliadis (2009). *Quickest Detection*. Cambridge University Press.
2. E. Brodsky and B. S. Darkhovsky (2013). *Nonparametric Methods in Change Point Problems*. Springer.
3. M. Csörgő and L. Horváth (1997). *Limit Theorems in Change-Point Analysis*. Wiley.
4. G. J. Ross, D. K. Tasoulis, N. M. Adams (2011). *Nonparametric Monitoring of Data Streams for Changes in Location and Scale*. Technometrics, 53(4).
5. L. Chu and H. Chen (2019). *Asymptotic distribution-free change-point detection for multivariate and non-euclidean data*. The Annals of Statistics, 47(1).
6. A. N. Pettitt (1979). *A Non-Parametric Approach to the Change-Point Problem*. JRSS C, 28(2).
7. H. B. Mann (1945). *Nonparametric tests against trend*. Econometrica, 13.
8. M. G. Kendall (1975). *Rank Correlation Methods*. Griffin.

## License

[Apache License 2.0](LICENSE). Original code © 2020 Amazon.com, Inc. or its affiliates.
