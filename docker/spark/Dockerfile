# The course image ships Spark 4.1.2; the lab is pinned to Spark 4.1.3.
# This image is the course image, pinned by digest, with only Spark swapped for the
# official 4.1.3 release, checked against its published SHA-512. Everything else
# (Python, Java, Jupyter, SPARK_OPTS) is unchanged, and the container limits stay
# in the provided docker-compose.yml.
FROM quay.io/jupyter/pyspark-notebook:2026-07-13@sha256:edec05f88e1ef33b2b13fb7a28b31a9aa6c0029ac07097f62fd95a726fd04c59

ARG SPARK_VERSION=4.1.3
# From https://archive.apache.org/dist/spark/spark-4.1.3/spark-4.1.3-bin-hadoop3.tgz.sha512
ARG SPARK_SHA512=391d04f40da0f6e961513d1ad72a6e3d51aef99f751c835e058a329b01369d83d17c2a9c68fad6be9496eea6687107d0d3d6893f7a53f53ddbfe669022220523

USER root
# Install 4.1.3 next to 4.1.2, repoint the /usr/local/spark symlink the image uses
# (SPARK_HOME=/usr/local/spark), then remove 4.1.2 so nothing can load it by accident.
RUN curl -fsSL -o /tmp/spark.tgz \
        "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" \
 && echo "${SPARK_SHA512}  /tmp/spark.tgz" | sha512sum -c - \
 && tar -xzf /tmp/spark.tgz -C /usr/local \
 && rm /tmp/spark.tgz \
 && ln -sfn "/usr/local/spark-${SPARK_VERSION}-bin-hadoop3" /usr/local/spark \
 && rm -rf /usr/local/spark-4.1.2-bin-hadoop3
USER ${NB_UID}
