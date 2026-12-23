# One Dockerfile, two images: `docker build --target api .` and `docker build --target worker .`

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
# Restore first, from the project files only: this layer is cached until a .csproj or a package version changes,
# so editing code does not re-download every NuGet package.
COPY global.json Directory.Build.props Directory.Packages.props ./
COPY src/WebhookRelay.Core/WebhookRelay.Core.csproj src/WebhookRelay.Core/
COPY src/WebhookRelay.Api/WebhookRelay.Api.csproj src/WebhookRelay.Api/
COPY src/WebhookRelay.Worker/WebhookRelay.Worker.csproj src/WebhookRelay.Worker/
RUN dotnet restore src/WebhookRelay.Api/WebhookRelay.Api.csproj \
 && dotnet restore src/WebhookRelay.Worker/WebhookRelay.Worker.csproj
COPY src/ src/
RUN dotnet publish src/WebhookRelay.Api -c Release --no-restore -o /out/api \
 && dotnet publish src/WebhookRelay.Worker -c Release --no-restore -o /out/worker

# Runtime images carry no SDK and run as the non-root "app" user the .NET images provide.
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS api
WORKDIR /app
COPY --from=build /out/api .
USER $APP_UID
EXPOSE 8080
ENTRYPOINT ["dotnet", "WebhookRelay.Api.dll"]

FROM mcr.microsoft.com/dotnet/runtime:10.0 AS worker
WORKDIR /app
COPY --from=build /out/worker .
USER $APP_UID
ENTRYPOINT ["dotnet", "WebhookRelay.Worker.dll"]
