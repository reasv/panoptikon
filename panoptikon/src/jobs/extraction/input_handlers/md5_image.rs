use serde_json::json;

use crate::inferio_client::{InferenceFile, InferenceInput};
use crate::jobs::extraction::{ApiResult, ItemBudget, JobInputData};

use super::image_frames::load_frames;

/// `detect_outros` reaches the shared frame loader, which samples video the
/// same way `image_frames` does and is clamped the same way.
pub(super) async fn build_md5_image_inputs(
    index_db: &str,
    item: &JobInputData,
    detect_outros: bool,
    budget: &mut ItemBudget<'_>,
) -> ApiResult<Vec<InferenceInput>> {
    let frames = load_frames(index_db, item, detect_outros, None, budget).await?;
    let frame = frames.into_iter().next();

    Ok(vec![InferenceInput::new(
        json!({"md5": item.md5}),
        frame.map(|bytes| InferenceFile::Bytes(bytes.into())),
    )])
}
