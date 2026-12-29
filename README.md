<p align="center">
  <img src="assets/cover.png" alt="Cover: three clusters of spheres inside rings, with a few outliers around them" width="100%" />
</p>

# k-Centers with Outliers in MapReduce

Given a set of points, the k-center problem asks for the `k` centers that keep every point as close as possible to one of them. A few distant points can ruin the solution, so this version is allowed to ignore up to `z` outliers.

The repository contains three implementations, developed for the [Big Data Computing course](https://didattica.unipd.it/off/2021/LM/IN/IN2371/002PD/INP7079233/G2GR2) at the University of Padova:

| Folder | Version | When to use it |
| --- | --- | --- |
| [`sequential`](sequential) | Standard algorithm | Easiest to read |
| [`sequential_optimized`](sequential_optimized) | Faster algorithm, based on dynamic programming | One machine |
| [`MapReduce`](MapReduce) | Coreset-based strategy with PySpark | Large or distributed datasets |

The code relies on a few basic modules, such as NumPy and SciPy, so it is easy to run in a distributed environment. Each folder includes small test datasets.

<p align="center">
  <img src="sequential/kcenter_k3_z1_test.png" alt="Points connected to their closest center, with k = 3 and z = 1" width="400" />
</p>
<p align="center"><em>Result in two dimensions with 3 centers and at most 1 outlier.</em></p>

## Installation

```bash
git clone https://github.com/nicolezattarin/MapReduce-kcenters-outliers.git
cd MapReduce-kcenters-outliers
pip install numpy scipy matplotlib seaborn pyspark
```

PySpark also needs Java. See the [official installation guide](https://spark.apache.org/docs/latest/api/python/getting_started/install.html) if you have problems.

## Usage

The input is a text file with one point per line and its coordinates separated by commas.

**Sequential version:**

```bash
cd sequential
python sandbox.py data/testdataHW2.txt 3 1
```

The arguments are the file, the number of centers `k` and the number of outliers `z`. The script prints the value of the objective function and the running time, and saves a plot when the points have two dimensions.

**Optimized version**, from Python:

```python
# run from the sequential_optimized folder
from kcenters_outliers import SeqWeightedOutliers, ComputeObjective

with open('data/testdataHW2.txt') as f:
    points = [tuple(map(float, line.split(','))) for line in f]

weights = [1] * len(points)
centers = SeqWeightedOutliers(points, weights, k=3, z=1, alpha=0)
print(centers, ComputeObjective(points, centers, z=1))
```

**MapReduce version:**

```bash
cd MapReduce
python MRKcenters.py data/test.txt 3 1 2
```

The last argument, `L`, is the number of partitions.

## License

Released under the [GNU General Public License](LICENSE).
