// create and run RabbitMQ docker image
docker run --rm -it -p 15672:15672 -p 5672:5672 rabbitmq:3-management 

// Nuget build
dotnet pack RabbitMQClient.csproj -o ./nupkgs -c Release /p:PackageVersion=1.0.0
dotnet pack RabbitMQClient.csproj -o ./nupkgs -c Debug /p:PackageVersion=1.0.1