//! Unit tests moved out of `src/` so the lib is not compiled a second time as a test target.
#![allow(non_snake_case)]
mod registry__core__configmap;
mod registry__core__endpoint;
mod registry__core__event;
mod registry__core__limitrange;
mod registry__core__namespace;
mod registry__core__node;
mod registry__core__persistentvolume;
mod registry__core__persistentvolumeclaim;
mod registry__core__pod;
mod registry__core__podtemplate;
mod registry__core__replicationcontroller;
mod registry__core__resourcequota;
mod registry__core__secret;
mod registry__core__service__alloc;
mod registry__core__service__allocator;
mod registry__core__service__allocator__storage;
mod registry__core__service__ipallocator;
mod registry__core__service__ipallocator__repair;
mod registry__core__service__portallocator;
mod registry__core__service__portallocator__operation;
mod registry__core__service__portallocator__repair;
mod registry__core__service__storage;
