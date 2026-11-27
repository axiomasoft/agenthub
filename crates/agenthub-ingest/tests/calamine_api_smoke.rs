use std::io::Cursor;

use calamine::{Reader, Xls, Xlsb, Xlsx};

type WorkbookSource = Cursor<Vec<u8>>;

fn check_formula_api<R: Reader<WorkbookSource>>() {
    let _ = R::worksheet_formula;
}

#[test]
fn calamine_workbook_api_compiles() {
    check_formula_api::<Xlsx<WorkbookSource>>();
    check_formula_api::<Xls<WorkbookSource>>();
    check_formula_api::<Xlsb<WorkbookSource>>();

    let _ = Xlsx::<WorkbookSource>::load_merged_regions;
    let _ = Xlsx::<WorkbookSource>::merged_regions_by_sheet;
    let _ = Xlsx::<WorkbookSource>::worksheet_merge_cells;
    let _ = Xls::<WorkbookSource>::worksheet_merge_cells;
}
