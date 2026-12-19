# grpc-utils

A npm library for creating and managing Remote Procedure Call (RPC) services, handling various data transformations, stream processing, and context defaults. It provides a structured approach to implementing RPC services 

## bson

`bson` is a peer dependency (`^6.8.0 || ^7.0.0`) so that ObjectIds decoded here come from the same bson copy as your MongoDB driver (the driver rejects ObjectIds from a different bson major). Let your package manager reuse the copy the driver depends on; if it installs two, declare `bson` in your own `package.json` at the major your driver uses.

## Tests

Run tests locally using `npm test`

## Deploy

First ensure changes have passed tests, version change updated in package.json and changes have been PR'd, run:
`npm postversion`

## VSCode Devcontainer
The VSCode devcontainer uses a private image for the ortoo organisation, it can be safely ignored by anyone else using this package.