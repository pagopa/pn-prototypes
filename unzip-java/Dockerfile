FROM amazoncorretto:17@sha256:4400e7d9153fb70c2f369b4afa427e81b67a93fe224d55da3839565de003d599
WORKDIR /app
COPY target/unzip-java-1.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]