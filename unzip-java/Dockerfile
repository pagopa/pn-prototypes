FROM amazoncorretto:17@sha256:63909ab3207e3069b87acbdde86854b19f0ced86bdd71a2c08ea9aacd0b9279f
WORKDIR /app
COPY target/unzip-java-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]