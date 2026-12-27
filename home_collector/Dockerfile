ARG BUILD_FROM
FROM $BUILD_FROM

# Python's standard library only: no pip packages.
RUN apk add --no-cache python3

# ffmpeg takes stills from the feeder's clips (birds_job.py, 1.0.105). On its own, and allowed to fail: without it the add-on still
# builds and runs, and a visit goes with its photo alone.
RUN apk add --no-cache ffmpeg || true

# The whole folder, so optional job modules beside collector.py (movies_job.py, R-0378) ride along.
COPY . /app/
RUN chmod a+x /app/run.sh

CMD [ "/app/run.sh" ]
