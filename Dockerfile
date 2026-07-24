FROM alpine:latest
WORKDIR /app
COPY target/x86_64-unknown-linux-musl/release/Kestrel /app/Kestrel
EXPOSE 3000
ENV RUST_LOG=info
CMD [ "./Kestrel" ]
