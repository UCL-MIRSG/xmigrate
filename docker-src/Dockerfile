# The defaults build XNAT 1.9. The tests pass other values to build XNAT 1.10; see
# XNAT_TEST_VERSIONS in tests/_helper_functions.py, which must be kept in step with these.
# XNAT 1.9 needs Java 8; XNAT 1.10 needs Java 21.
ARG TOMCAT_TAG=9-jre8-temurin-noble
FROM tomcat:${TOMCAT_TAG}

## Build arguments
# XNAT 1.9 releases are published from NrgXnat/xnat-web, XNAT 1.10 from NrgXnat/xnat
ARG XNAT_WAR_REPO=NrgXnat/xnat-web
ARG XNAT_VERSION=1.9.3.10
# Container service 3.9+ only runs on XNAT 1.10; XNAT 1.9 needs 3.8.x
ARG XNAT_CS_PLUGIN_VERSION=3.8.2
ARG XNAT_BATCH_LAUNCH_PLUGIN_VERSION=0.9.0
ARG XNAT_OHIF_VIEWER_VERSION=3.7.2
# The OHIF jar's file name isn't consistent between releases (some have a -fat suffix)
ARG XNAT_OHIF_VIEWER_JAR=ohif-viewer-3.7.2.jar
ARG XNAT_ROOT=/data/xnat
ARG XNAT_HOME=${XNAT_ROOT}/home
ARG TOMCAT_XNAT_FOLDER_PATH=${CATALINA_HOME}/webapps/ROOT

## Environment variables
# Kept explicit to ensure 'make-xnat-config.sh' has everything it needs
ENV XNAT_HOME=${XNAT_HOME} \
    XNAT_DATASOURCE_DRIVER=org.postgresql.Driver \
    XNAT_DATASOURCE_PASSWORD=xnat \
    XNAT_DATASOURCE_URL=jdbc:postgresql://localhost:5432/xnat \
    XNAT_DATASOURCE_USERNAME=xnat \
    XNAT_HIBERNATE_DIALECT=org.hibernate.dialect.PostgreSQL9Dialect \
    PGPASSWORD=xnat \
    CATALINA_OPTS="-Xms512m -Xmx2g -Dxnat.home=${XNAT_HOME}"

## System dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    docker.io \
    openssl \
    postgresql-16 \
    postgresql-client-16 \
    supervisor \
    unzip \
    && rm -rf /var/lib/apt/lists/*

## Prepare filesystem
RUN mkdir -p \
    "${TOMCAT_XNAT_FOLDER_PATH}" "${XNAT_HOME}/config" "${XNAT_HOME}/logs" \
    "${XNAT_HOME}/plugins" "${XNAT_HOME}/work" "${XNAT_ROOT}/archive" \
    "${XNAT_ROOT}/build" "${XNAT_ROOT}/cache" "${XNAT_ROOT}/ftp" \
    "${XNAT_ROOT}/pipeline" "${XNAT_ROOT}/prearchive" \
    /run/postgresql /var/lib/postgresql/data /var/lib/postgresql/certs \
    /client-certs /var/log/tomcat \
    && chown -R postgres:postgres \
    /var/lib/postgresql/data \
    /var/lib/postgresql/certs \
    /run/postgresql \
    /client-certs \
    && rm -rf "${CATALINA_HOME}/webapps/"*

## XNAT and plugins
WORKDIR /tmp
RUN curl -fSL -o xnat.war \
    "https://github.com/${XNAT_WAR_REPO}/releases/download/${XNAT_VERSION}/xnat-web-${XNAT_VERSION}.war" \
    && unzip -o xnat.war -d "${TOMCAT_XNAT_FOLDER_PATH}" \
    && curl -fSL -o "${XNAT_HOME}/plugins/container-service.jar" \
    "https://github.com/NrgXnat/container-service/releases/download/${XNAT_CS_PLUGIN_VERSION}/container-service-${XNAT_CS_PLUGIN_VERSION}-fat.jar" \
    && curl -fSL -o "${XNAT_HOME}/plugins/batch-launch.jar" \
    "https://github.com/NrgXnat/batch-launch-plugin/releases/download/${XNAT_BATCH_LAUNCH_PLUGIN_VERSION}/batch-launch-${XNAT_BATCH_LAUNCH_PLUGIN_VERSION}-xpl.jar" \
    && curl -fSL -o "${XNAT_HOME}/plugins/ohif-viewer.jar" \
    "https://github.com/xnatworks/ohif-viewer-xnat-plugin/releases/download/${XNAT_OHIF_VIEWER_VERSION}/${XNAT_OHIF_VIEWER_JAR}" \
    && rm -rf /tmp/*

## Database initialisation
USER postgres

# Generate self-signed certificates for PostgreSQL and client authentication
RUN /usr/lib/postgresql/16/bin/initdb --pgdata=/var/lib/postgresql/data \
    && openssl req -new -x509 -days 365 -nodes \
    -out /var/lib/postgresql/certs/root.crt \
    -keyout /var/lib/postgresql/certs/root.key \
    -subj "/CN=test-ca" \
    && openssl req -new -nodes \
    -out /var/lib/postgresql/certs/server.csr \
    -keyout /var/lib/postgresql/certs/server.key \
    -subj "/CN=localhost" \
    && openssl x509 -req -days 365 \
    -in /var/lib/postgresql/certs/server.csr \
    -CA /var/lib/postgresql/certs/root.crt \
    -CAkey /var/lib/postgresql/certs/root.key \
    -CAcreateserial \
    -out /var/lib/postgresql/certs/server.crt \
    && openssl req -new -nodes \
    -out /var/lib/postgresql/certs/client.csr \
    -keyout /var/lib/postgresql/certs/client.key \
    -subj "/CN=xnat" \
    && openssl x509 -req -days 365 \
    -in /var/lib/postgresql/certs/client.csr \
    -CA /var/lib/postgresql/certs/root.crt \
    -CAkey /var/lib/postgresql/certs/root.key \
    -CAcreateserial \
    -out /var/lib/postgresql/certs/client.crt \
    && cp /var/lib/postgresql/certs/root.crt /client-certs/root.crt \
    && cp /var/lib/postgresql/certs/client.crt /client-certs/client.crt \
    && cp /var/lib/postgresql/certs/client.key /client-certs/client.key \
    && chmod 600 \
    /var/lib/postgresql/certs/server.key \
    /var/lib/postgresql/certs/client.key \
    /client-certs/client.key

# Configure PostgreSQL for SSL and client certificate authentication
RUN printf "listen_addresses = '*'\n" >> /var/lib/postgresql/data/postgresql.conf \
    && printf "ssl = on\n" >> /var/lib/postgresql/data/postgresql.conf \
    && printf "ssl_ca_file = '/var/lib/postgresql/certs/root.crt'\n" >> /var/lib/postgresql/data/postgresql.conf \
    && printf "ssl_cert_file = '/var/lib/postgresql/certs/server.crt'\n" >> /var/lib/postgresql/data/postgresql.conf \
    && printf "ssl_key_file = '/var/lib/postgresql/certs/server.key'\n" >> /var/lib/postgresql/data/postgresql.conf

# Configure pg_hba.conf for SCRAM authentication and client certificate verification
RUN printf "local all all trust\n" > /var/lib/postgresql/data/pg_hba.conf \
    && printf "host all all 127.0.0.1/32 scram-sha-256\n" >> /var/lib/postgresql/data/pg_hba.conf \
    && printf "host all all ::1/128 scram-sha-256\n" >> /var/lib/postgresql/data/pg_hba.conf \
    && printf "hostssl all all all scram-sha-256 clientcert=verify-ca\n" >> /var/lib/postgresql/data/pg_hba.conf \
    && chown -R postgres:postgres \
    /var/lib/postgresql/data \
    /var/lib/postgresql/certs \
    /client-certs

# hadolint ignore=DL3002
USER root

## Configuration and launch scripts
COPY make-xnat-config.sh /usr/local/bin/
RUN /usr/local/bin/make-xnat-config.sh && rm /usr/local/bin/make-xnat-config.sh

COPY launch-xnat.sh XNAT.sql /
COPY xnat-prefs-init.ini "${XNAT_HOME}/config/prefs-init.ini"
COPY supervisord.conf /etc/supervisord.conf

EXPOSE 8080
EXPOSE 5432

# Ensures test suite waits until XNAT is responding
HEALTHCHECK --interval=15s --timeout=5s --start-period=60s \
    CMD code=$(curl -s -o /dev/null -w "%{http_code}" http://localhost:8080/data/system/version) \
    && { [ "$code" = 200 ] || [ "$code" = 401 ]; } || exit 1

CMD ["/usr/bin/supervisord", "-c", "/etc/supervisord.conf"]
