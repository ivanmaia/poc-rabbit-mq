FROM rabbitmq:3.13-management

# consistent_hash_exchange já vem bundled no RabbitMQ 3.13
# delayed_message_exchange precisa ser baixado separadamente
RUN apt-get update -y && apt-get install -y --no-install-recommends wget && \
    wget -q https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/releases/download/v3.13.0/rabbitmq_delayed_message_exchange-3.13.0.ez \
         -O /opt/rabbitmq/plugins/rabbitmq_delayed_message_exchange-3.13.0.ez && \
    rabbitmq-plugins enable --offline \
        rabbitmq_delayed_message_exchange \
        rabbitmq_consistent_hash_exchange && \
    apt-get purge -y wget && rm -rf /var/lib/apt/lists/*
