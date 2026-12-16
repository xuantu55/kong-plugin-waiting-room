# Dockerfile for Kong with Waiting Room plugin

FROM kong:3.9.1@sha256:7512bfa30d96709a9dede46c723b2c57b6fa61f4cbb797adf20f531d3e0266dc

# Switch to root for installation
USER root

# Copy the whole plugin tree (modules and vendor/) in the standard Kong layout
COPY kong/plugins/waiting-room/ /usr/local/share/lua/5.1/kong/plugins/waiting-room/

# Set ownership
RUN chown -R kong:kong /usr/local/share/lua/5.1/kong/plugins/waiting-room

# Switch back to kong user
USER kong

# Environment variables
ENV KONG_PLUGINS=bundled,waiting-room
ENV KONG_PLUGINS_ORDER=waiting-room
