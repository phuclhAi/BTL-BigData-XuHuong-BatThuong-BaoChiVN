# Spark 3.5.6 + thư viện tách từ tiếng Việt (pyvi) và pandas/pyarrow cho pandas UDF (tách từ theo lô).
FROM apache/spark:3.5.6-python3
USER root
RUN pip3 install --no-cache-dir "pyvi==0.1.1" "pandas<2.1" "pyarrow<15" "numpy<1.25" \
 && python3 -c "from pyvi import ViTokenizer; print(ViTokenizer.tokenize('Hà Nội mưa lớn gây ngập úng'))"
USER spark
