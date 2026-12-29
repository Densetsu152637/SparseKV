//! Exercise the release through the adapter's public API as a separate crate.

use sparsekv_farwake::ecs::Kernel;

#[test]
fn exported_kernel() -> Result<(), Box<dyn std::error::Error>> {
    let mut kernel = Kernel::new()?;
    let entity = kernel.spawn()?;
    assert!(kernel.is_alive(entity));
    Ok(())
}
