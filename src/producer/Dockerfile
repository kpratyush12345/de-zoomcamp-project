FROM python:3.10

WORKDIR /app

COPY . .

RUN pip install pandas kafka-python

CMD ["python", "src/producer/producer_accidents.py"]