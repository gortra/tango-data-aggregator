# Test image. Newest Python for which PyTango, NumPy, and numcodecs
# publish wheels. Python 3.15 has no numcodecs wheel, so pip would
# compile it and the slim image has no compiler.
FROM python:3.14.11-slim

WORKDIR /src
COPY pyproject.toml README.md ./
COPY tangods_data_aggregator ./tangods_data_aggregator
# The server extra brings PyTango. The gui extra is for the config page; the
# device servers do not import it.
RUN pip install --no-cache-dir '.[server,gui]'
