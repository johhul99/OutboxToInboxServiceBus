FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY OutboxToInboxServiceBus/Producer/Producer.csproj ./
RUN dotnet restore
COPY OutboxToInboxServiceBus/Connections.cs /
COPY OutboxToInboxServiceBus/Producer/ ./
RUN dotnet publish -c Release --no-restore -o /app /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /app .
USER $APP_UID
ENTRYPOINT ["dotnet", "Producer.dll"]
