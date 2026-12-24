FROM grafana/grafana:11.6.5
ENV GF_PATHS_PLUGINS=/opt/grafana-plugins
USER root
RUN mkdir -p /opt/grafana-plugins && chown 472:0 /opt/grafana-plugins
USER 472
RUN grafana cli --pluginsDir /opt/grafana-plugins plugins install grafana-clickhouse-datasource 4.9.0
