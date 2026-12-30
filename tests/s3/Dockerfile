# The S3 tests of Ceph, and what they need.
FROM python:3.13-slim-trixie
# All of them fixed, as a new boto3 can send other requests
RUN pip install --no-cache-dir --root-user-action=ignore \
    boto3==1.45.10 botocore==1.45.10 httplib2==0.32.1 isodate==0.7.2 lxml==6.2.1 munch==4.0.0 \
    pytest==9.2.0 pytest-timeout==2.4.0 pytest-xdist==3.9.0 pytz==2026.6 PyYAML==6.0.5 requests==2.34.2
ADD https://github.com/ceph/s3-tests/archive/5b3987116eca0b4b8fa57d6b10f3db57bab196b6.tar.gz /tmp/tests.tar.gz
RUN mkdir /s3-tests && tar -xzf /tmp/tests.tar.gz --strip-components=1 -C /s3-tests
WORKDIR /s3-tests
