# Observer image: the static understudy binary and nothing else.
#
#   bash scripts/observe.sh --test tests/m1-datagen.yaml --target targets/local.yaml
#
# Running the observer in a container on the same Docker VM as the generator puts both on
# one kernel clock (ADR-0003). The binary is built outside (CGO_ENABLED=0, static), so the
# image needs no libc, shell or CA bundle: Understudy speaks plain HTTP to exporters and
# PLAINTEXT to Kafka in M1.
FROM scratch
ARG BIN
COPY ${BIN} /understudy
ENTRYPOINT ["/understudy"]
