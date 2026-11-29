fn main() {
    tonic_prost_build::compile_protos("proto/mesh.proto").unwrap();
}
