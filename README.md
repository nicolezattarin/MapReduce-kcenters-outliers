<p align="center">
  <img src="assets/cover.png" alt="Map-like scatter of points with three centers, their radius and the points treated as outliers in red" width="100%" />
</p>

# MapReduce k-centers with outliers

Repository based on the course [Big data computing @ Unipd](https://didattica.unipd.it/off/2021/LM/IN/IN2371/002PD/INP7079233/G2GR2), we provide the implementation of a sequential k-centers algorithm capable of dealing with outliers. Moreover, we apply it on a coreset-based MapReduce strategy.

Note that the code is structured in such a way as to use just a few, basic python modules (e.g. numpy, scipy), in order to make it easy to use in a distributed environment and to avoid portability issues.

Each algorithm is also provided with a simple and small test dataset.

## Installation
To install pyspark on your local machine, please refer to the [official installation guide](https://spark.apache.org/docs/latest/api/python/getting_started/install.html) or [specific python instructions](http://www.dei.unipd.it/~capri/BDC/PythonInstructions.html).

## Overview
### k-centers with outliers:

**Standard version**

In [sequential](https://github.com/nicolezattarin/MapReduce-kcenters-outliers/tree/main/sequential) we develop a sequential algorithm to find the centers of clusters in presence of outliers.
Given a set P of points and two integers k and z, the model finds the k centers of clusters in P, with at most z outliers. A method to compute the loss function is also provided.
A 2 dimensional example follows:
<p align="center">
  <img src="sequential/kcenter_k3_z1_test.png" width="400" />
</p>

**Optimized version**

Even though the first version of the code is more intuitive, it is not the most efficient one. Nevertheless, to deal with big data, an algorithm must not only take care of memory, but also be fast. In [sequential_optimized](https://github.com/nicolezattarin/MapReduce-kcenters-outliers/tree/main/sequential_optimized) we provide the optimized version of the algorithm, in which the speed up is achieved by applying a dynamic programming approach.

### MapReduce

In [MapReduce](MapReduce) we apply the algorithm within a coreset-based MapReduce strategy with PySpark. From that folder, run:
```
python MRKcenters.py <filepath> <k> <z> <L>
```
where `k` is the number of centers, `z` the number of outliers and `L` the number of partitions.


