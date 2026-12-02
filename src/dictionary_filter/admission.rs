//! Conservative performance admission. Missing or mixed metadata keeps ordinary views.
use datafusion::parquet::{
    basic::{Encoding, PageType, Type},
    file::metadata::{PageEncodingStats, ParquetMetaData},
};
fn dictionary_pages(stats: Option<&Vec<PageEncodingStats>>) -> bool {
    let Some(stats) = stats else { return false };
    let mut data = false;
    for stat in stats {
        if stat.count <= 0 {
            return false;
        }
        match stat.page_type {
            PageType::DATA_PAGE | PageType::DATA_PAGE_V2 => {
                if !matches!(
                    stat.encoding,
                    Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
                ) {
                    return false;
                }
                data = true;
            }
            PageType::DICTIONARY_PAGE => {
                if stat.encoding != Encoding::PLAIN {
                    return false;
                }
            }
            _ => return false,
        }
    }
    data
}
pub fn admits(metadata: &ParquetMetaData, name: &str) -> bool {
    let descriptor = metadata.file_metadata().schema_descr();
    let Some(index) = descriptor
        .columns()
        .iter()
        .position(|c| c.name() == name && c.path().parts().len() == 1)
    else {
        return false;
    };
    let c = descriptor.column(index);
    c.physical_type() == Type::BYTE_ARRAY
        && c.max_rep_level() == 0
        && c.max_def_level() <= 1
        && metadata.num_row_groups() > 0
        && metadata.row_groups().iter().all(|rg| {
            let column = rg.column(index);
            column.num_values() > 0
                && column.dictionary_page_offset().is_some()
                && match column.page_encoding_stats_mask() {
                    Some(mask) => {
                        mask.is_only(Encoding::RLE_DICTIONARY)
                            || mask.is_only(Encoding::PLAIN_DICTIONARY)
                    }
                    None => dictionary_pages(column.page_encoding_stats()),
                }
        })
}
#[cfg(test)]
mod tests {
    use super::*;
    fn page(kind: PageType, encoding: Encoding, count: i32) -> PageEncodingStats {
        PageEncodingStats {
            page_type: kind,
            encoding,
            count,
        }
    }
    #[test]
    fn only_complete_dictionary_evidence_is_admitted() {
        let dictionary = page(PageType::DICTIONARY_PAGE, Encoding::PLAIN, 1);
        let encoded = page(PageType::DATA_PAGE, Encoding::RLE_DICTIONARY, 2);
        assert!(dictionary_pages(Some(&vec![
            dictionary.clone(),
            encoded.clone()
        ])));
        assert!(dictionary_pages(Some(&vec![page(
            PageType::DATA_PAGE_V2,
            Encoding::RLE_DICTIONARY,
            1
        )])));
        assert!(!dictionary_pages(None));
        assert!(!dictionary_pages(Some(&vec![])));
        assert!(!dictionary_pages(Some(&vec![dictionary])));
        for encoding in [Encoding::PLAIN, Encoding::DELTA_BYTE_ARRAY] {
            assert!(!dictionary_pages(Some(&vec![
                encoded.clone(),
                page(PageType::DATA_PAGE, encoding, 1)
            ])));
        }
        for count in [0, -1] {
            assert!(!dictionary_pages(Some(&vec![page(
                PageType::DATA_PAGE,
                Encoding::RLE_DICTIONARY,
                count
            )])))
        }
    }
}
