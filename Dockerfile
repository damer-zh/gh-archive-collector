FROM mcr.microsoft.com/dotnet/sdk:9.0 AS build
WORKDIR /src
COPY src/Collector/Collector.csproj src/Collector/
RUN dotnet restore src/Collector/Collector.csproj
COPY src/Collector/ src/Collector/
RUN dotnet publish src/Collector/Collector.csproj -c Release -o /out --no-restore

FROM mcr.microsoft.com/dotnet/runtime:9.0
WORKDIR /app
COPY --from=build /out/ ./
COPY schemas/ ./schemas/
ENV COLLECTOR_RAW_DIR=/data/raw COLLECTOR_SCHEMA_DIR=/app/schemas
USER 1000:1000
ENTRYPOINT ["dotnet", "/app/Collector.dll"]
