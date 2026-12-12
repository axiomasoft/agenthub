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

    let _ = Xlsx::<WorkbookSource>::merge_cells_by_sheet_name;
    let _ = Xls::<WorkbookSource>::merge_cells_by_sheet_name;
    let _ = Xlsb::<WorkbookSource>::merge_cells_by_sheet_name;
}
