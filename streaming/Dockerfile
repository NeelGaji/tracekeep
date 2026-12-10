FROM apache/spark:3.5.5-java17-python3
USER root
RUN python3 -m pip install --no-cache-dir 'numpy<2' 'pandas>=2.1,<3' 'pyarrow>=14,<20' 'PyYAML>=6,<7' 'confluent-kafka>=2.6,<3'
ENV PYTHONPATH=/workspace/src PYSPARK_PYTHON=python3
WORKDIR /workspace
