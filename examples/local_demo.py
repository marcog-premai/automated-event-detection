"""
Pure-local demo of Automated Event Detection (AED).

Generates a synthetic time series with known regime shifts (change points),
runs the streaming Modified Practical Pettitt (MPP) test over it, and saves an
annotated plot. No AWS credentials or services are required.

Usage:
    python examples/local_demo.py
    python examples/local_demo.py --alpha 0.01 --startup 5 --window 5 \
        --practicalthreshold 0 --output aed_demo.png --seed 42
"""

import argparse
import os
import sys

import numpy as np

# Make the core algorithm importable when running from the repo root.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from amazon_aed import AmazonAED  # noqa: E402


def get_args():
    parser = argparse.ArgumentParser(
        description="Local AED demo: synthetic regime shifts + streaming MPP detection."
    )
    parser.add_argument("-a", "--alpha", type=float, default=0.01,
                        help="AED alpha level (smallest change to identify).")
    parser.add_argument("-w", "--window", type=int, default=5,
                        help="AED change difference window (points around the change).")
    parser.add_argument("-x", "--startup", type=int, default=5,
                        help="Number of samples in the AED initialization stage.")
    parser.add_argument("-p", "--practicalthreshold", type=float, default=0.0,
                        help="AED practical significance threshold.")
    parser.add_argument("-o", "--output", type=str, default="aed_demo.png",
                        help="Path of the annotated output plot.")
    parser.add_argument("--seed", type=int, default=42, help="RNG seed.")
    parser.add_argument("--no-show", action="store_true",
                        help="Do not open an interactive window; only save the plot.")
    return parser.parse_args()


def generate_series(seed=42):
    """Piecewise-constant means with Gaussian noise; returns (2D series, true change idx)."""
    rng = np.random.default_rng(seed)
    means = [30, 33, 55, 45, 37, 62]
    times = [100, 40, 30, 80, 50, 30]
    scale = 1.5

    blocks = [m + rng.normal(scale=scale, size=(t, 1)) for m, t in zip(means, times)]
    series = blocks[0]
    for b in blocks[1:]:
        series = np.vstack([series, b])

    # True change points are the cumulative regime boundaries (excluding the end).
    true_changes = np.cumsum(times)[:-1].tolist()
    return series, true_changes


def main():
    args = get_args()
    series, true_changes = generate_series(seed=args.seed)
    print(f"Generated series with {len(series)} points; "
          f"true regime shifts near indices {true_changes}")

    aed = AmazonAED()
    aed.streamingMPP(
        series,
        startup=args.startup,
        alpha_level=args.alpha,
        change_difference_window=args.window,
        confidence_intervals=None,
        practical_significance_threshold=args.practicalthreshold,
    )

    print("\nChange points detected:")
    print("Time_changed  Time_detected   Magnitude      p_value")
    for ch, det, mag, p in zip(
        aed.change_points, aed.detection_points, aed.magnitudes, aed.p_value_change_points
    ):
        print(f"{int(ch):>12d}  {int(det):>13d}  {float(mag):>11.3f}  {float(p):>12.3e}")

    # Annotated plot: data (black), true shifts (blue up), detections (red down).
    import matplotlib

    if args.no_show:
        matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    y = [series.min()] * len(true_changes)
    plt.figure(figsize=(11, 5))
    plt.plot(series, color="k", linewidth=0.8, label="data")
    plt.scatter(true_changes, y, color="b", marker="^", s=60, label="true change")
    det_y = [series.min()] * len(aed.detection_points)
    plt.scatter(aed.detection_points, det_y, color="r", marker="v", s=60,
                label="AED detection")
    plt.ylabel("Data value")
    plt.xlabel("Sample index")
    plt.title("Automated Event Detection (streaming MPP) on a synthetic series")
    plt.legend(loc="upper right")
    plt.tight_layout()
    plt.savefig(args.output, dpi=150)
    print(f"\nSaved annotated plot to {args.output}")
    if not args.no_show:
        plt.show()


if __name__ == "__main__":
    main()
