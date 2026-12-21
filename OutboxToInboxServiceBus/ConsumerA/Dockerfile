FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY OutboxToInboxServiceBus/ConsumerA/ConsumerA.csproj ./
RUN dotnet restore
COPY OutboxToInboxServiceBus/Connections.cs OutboxToInboxServiceBus/InboxWorker.cs /
COPY OutboxToInboxServiceBus/ConsumerA/ ./
RUN dotnet publish -c Release --no-restore -o /app /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /app .
USER $APP_UID
ENTRYPOINT ["dotnet", "ConsumerA.dll"]
