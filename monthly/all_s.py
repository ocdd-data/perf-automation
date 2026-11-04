import os
import csv
import calendar
from datetime import datetime, timedelta

import pandas as pd
from dotenv import load_dotenv

from utils.helpers import Query, Redash
from utils.slack import SlackBot


# Column order of the Monthly Operational Matrix sheet's product tabs (after trip_month)
_RATES = ['all_rider_count', 'finished_rider_count', 'all_driver_count', 'finished_driver_count', 'finish_rate',
          'match_rate', 'rc_before_dispatch_rate', 'rc_after_dispatch_rate', 'rc_rate', 'dc_rate', 'expired_rate',
          'total_finished_rides']
_PAYMENTS = ['cash_fin_trip_gmv', 'credit_card_fin_trip_gmv', 'tadapay_fin_trip_gmv', 'others_fin_trip_gmv',
             'cash_fin_trip', 'credit_card_fin_trip', 'tadapay_fin_trip', 'others_fin_trip']
_GMV = ['gmv_non_discount_trips', 'gmv_discount_trips', 'total_discount']
SG_COLS = _RATES + ['discount_rides', 'total_booking', 'gmv'] + _GMV + _PAYMENTS
KH_COLS = _RATES + ['discount_finished_rides', 'total_booking', 'gmv', 'gmv_usd'] + _GMV + _PAYMENTS
SEA_COLS = _RATES + ['discount_finished_rides', 'total_booking', 'gmv'] + _GMV + _PAYMENTS
NY_COLS = _RATES + ['discount_finished_rides', 'total_booking', 'gmv'] + _GMV + [
  'rider_system_fee', 'driver_system_fee', 'credit_card_fin_trip_gmv', 'others_fin_trip_gmv',
  'credit_card_fin_trip', 'others_fin_trip']

# (region, car_type) -> (sheet tab, columns). NY Saver was discontinued in Sep 2026; its tab is no longer filled.
SHEET_TABS = {
  ('SG', 'AnyTada'): ('SG_AnyTada', SG_COLS), ('SG', 'Taxi'): ('SG_Taxi', SG_COLS),
  ('SG', 'PH'): ('SG_PH', SG_COLS), ('SG', 'EV'): ('SG_Economy_EV', SG_COLS),
  ('KH', '3W'): ('KH_3W', KH_COLS), ('KH', '4W'): ('KH_4W', KH_COLS), ('KH', 'Bike'): ('KH_Bike', KH_COLS),
  ('VN', 'Car'): ('VN_Car', SEA_COLS), ('VN', 'Bike'): ('VN_Bike', SEA_COLS),
  ('TH', 'Car'): ('TH_Car', SEA_COLS), ('TH', 'Bike'): ('TH_Bike', SEA_COLS),
  ('NY', 'NY Ride'): ('NY Ride', NY_COLS), ('NY', 'NY Save Throo'): ('NY Save Throo', NY_COLS),
  ('NY', 'NY Large'): ('NY Large', NY_COLS), ('NY', 'NY EV'): ('NY EV', NY_COLS),
  ('NY', 'NY Black'): ('NY Black', NY_COLS), ('NY', 'NY Black XL'): ('NY Black XL', NY_COLS),
  ('NY', 'NY WAV'): ('NY WAV', NY_COLS),
}
KH_T1_HEADERS = ['month', 'all_bookings', 'fin_trips', 'users want t1 bookings',
                 'users want t1 and get t1 drivers bookings', 'users want t1 and get t1 drivers finished trips',
                 'users not want t1 but get t1 drivers bookings', 'users not want t1 but get t1 drivers finished trips',
                 't1 drivers avg earning', 't1 drivers with finished trips', 'tt drivers avg earning', 'rolling_t1_su']


def write_sheet_rows(path, summary_cols, breakdown, t1, payment_regions, payment_row, start_date):
  """The month laid out like the Monthly Operational Matrix sheet, to copy in by hand: one block per tab
  (tab name, its header row(s), then the month's row in the tab's column order). Cells the sheet fills with
  a formula (Trip, GMV (SGD), the SGD-converted GMVs, the payment-method %s) are left blank, to be copied
  down from the month before. A product with no trips that month gets a row of 0s."""
  def cell(v):
    return '' if v is None or pd.isna(v) else v

  blocks = []
  blocks.append(('Sum(Trip, MVL)  - blank cells are formulas: copy them down from the month before',
                 [[h or '(formula)' for h, _ in summary_cols]],
                 [start_date] + [cell(v) for _, v in summary_cols[1:]]))

  heads = [[''], [''], ['trip_month']]
  row = [start_date]
  col = 1
  for region, buckets in payment_regions:
    heads[0] += [region] + [''] * 5
    heads[1] += ['Trips', '', '', '%', '', '']
    heads[2] += buckets + buckets
    row += [payment_row[col + i] for i in range(3)] + ['', '', '']
    col += 6
  blocks.append(('Payment Method  - % columns are formulas: copy them down from the month before', heads, row))

  products = {(r['region'], r['car_type']): r for r in breakdown.to_dict('records')}
  for key, (tab, cols) in SHEET_TABS.items():
    rec = products.get(key)
    if rec is None:
      values = [0] * len(cols)
    else:
      rec = {**rec, 'discount_rides': rec.get('discount_finished_rides')}
      values = [cell(rec.get(c)) for c in cols]
    blocks.append((tab if rec is not None else f'{tab}  - no trips this month', [['trip_month'] + cols], [start_date] + values))

  kh = t1[t1['trip_month'] == start_date].drop(columns=['region', 'trip_month'])
  blocks.append(('KH_T1_Perf', [KH_T1_HEADERS], [start_date] + [cell(v) for v in kh.iloc[0]]))

  with open(path, 'w', newline='', encoding='utf-8-sig') as f:
    w = csv.writer(f)
    for name, head_rows, values in blocks:
      w.writerow([name])
      w.writerows(head_rows)
      w.writerow(values)
      w.writerow([])
  return path


def main():
  load_dotenv()

  redash = Redash(key=os.getenv('REDASH_API_KEY'), base_url=os.getenv('REDASH_BASE_URL'))

  dt_format = '%Y-%m-%d'
  start_date = (datetime.today().replace(day=1) - timedelta(days=1)).replace(day=1).strftime(dt_format)

  start_dt = datetime.strptime(start_date, dt_format)
  end_date = start_dt.replace(day=calendar.monthrange(start_dt.year, start_dt.month)[1]).strftime(dt_format)
  date_range = {'Date Range': {'start': start_date, 'end': end_date}}

  output_date = start_dt.strftime('%b_%Y')

  queries = [[
    Query(2856, params={'date': start_date}),
    Query(2857, params={'date': start_date}),
    Query(3001, params={'date': start_date}),
    Query(3004, params={'date': start_date}),
    Query(1581),
    Query(7644, params={'date': start_date}),
    Query(7680, params={'date': start_date}),
    Query(6038, params=date_range),  # SG/KH/VN/TH/HK - Trips by payment method
    Query(7699, params=date_range),  # NY - Trips by payment method
  ]]

  for query_list in queries:
    redash.run_queries(query_list)

  df1 = redash.get_result(2856)  # SG - All trips breakdown by product
  df2 = redash.get_result(2857)  # KH/TH/VN - All trips breakdown by type
  df3 = redash.get_result(3001)  # GMV
  df4 = redash.get_result(3004)  # KH - T1
  df5 = redash.get_result(1581)  # KH - T1 signup
  df6 = redash.get_result(7644)  # NY - Total trips and GMV
  df7 = redash.get_result(7680)  # NY - Trips by product
  df8 = redash.get_result(6038)  # SG/KH/VN/TH/HK - Trips by payment method
  df9 = redash.get_result(7699)  # NY - Trips by payment method

  # ---- Summary: laid out to paste straight into the reporting sheet ----
  # Trip, GMV (SGD) and the unnamed exchange-rate columns are left blank:
  # the reporting sheet fills those itself.
  gmv_summary_df = pd.concat([df3, df6], ignore_index=True)
  gmv_summary_df['trip_month'] = pd.to_datetime(gmv_summary_df['trip_month']).dt.strftime('%Y-%m-%d')
  gmv_summary_df['region'] = gmv_summary_df['region'].str.upper()

  by_region = gmv_summary_df.groupby('region')[['total_finished_rides', 'gmv']].sum()

  def region_value(region, metric):
    return by_region.at[region, metric] if region in by_region.index else pd.NA

  # (header, value) in the reporting sheet's column order
  summary_cols = [('trip_month', start_date), ('Trip', pd.NA), ('GMV (SGD)', pd.NA)]
  for region, gmv_header, has_fx in [
    ('SG', 'GMV (SG)', False),
    ('KH', 'GMV (KH)', True),
    ('VN', 'GMV (VN)', True),
    ('TH', 'GMV (TH)', True),
    ('HK', 'GMV(HK)', True),
    ('NY', 'GMV(NY)', True),
  ]:
    summary_cols.append((f'Trip ({region})', region_value(region, 'total_finished_rides')))
    summary_cols.append((gmv_header, region_value(region, 'gmv')))
    if has_fx:
      summary_cols.append(('', pd.NA))

  summary = pd.DataFrame([[v for _, v in summary_cols]], columns=[h for h, _ in summary_cols])

  # ---- Breakdown: every region / car type stacked on one sheet ----
  sg = df1.rename(columns={'product_type': 'car_type'})
  sg.insert(0, 'region', 'SG')

  sea = df2.copy()
  kh_mask = sea['region'] == 'KH'
  sea.insert(sea.columns.get_loc('gmv') + 1, 'gmv_usd', pd.NA)
  sea.loc[kh_mask, 'gmv_usd'] = sea.loc[kh_mask, 'gmv'] / 4100

  ny = df7.rename(columns={'product_type': 'car_type'})
  ny.insert(0, 'region', 'NY')
  ny.insert(2, 'trip_month', start_date)

  # Row order of the breakdown sheet
  breakdown_order = [
    ('SG', 'AnyTada'), ('SG', 'Taxi'), ('SG', 'PH'), ('SG', 'EV'),
    ('KH', '3W'), ('KH', '4W'), ('KH', 'Bike'),
    ('VN', 'Car'), ('VN', 'Bike'),
    ('TH', 'Car'), ('TH', 'Bike'),
    ('NY', 'NY Ride'), ('NY', 'NY Save Throo'),  # NY Saver was discontinued in Sep 2026
    ('NY', 'NY Large'), ('NY', 'NY EV'), ('NY', 'NY Black'), ('NY', 'NY Black XL'), ('NY', 'NY WAV'),
  ]

  # Column order follows the KH/VN/TH query (gmv_usd sits next to gmv);
  # columns only one source has (e.g. NY fees) go at the end.
  combined = pd.concat([sea, sg, ny], ignore_index=True)
  combined['trip_month'] = pd.to_datetime(combined['trip_month'], format='mixed').dt.strftime('%Y-%m-%d')
  rows = pd.DataFrame(breakdown_order, columns=['region', 'car_type'])
  breakdown = rows.merge(combined, on=['region', 'car_type'], how='inner')

  df4['trip_month'] = pd.to_datetime(df4['trip_month'])
  df5['sign_up'] = pd.to_datetime(df5['sign_up'])
  df5_trimmed = df5[['sign_up', 'e_tt']]
  t1 = df4.merge(df5_trimmed, left_on='trip_month', right_on='sign_up', how='left')
  t1['trip_month'] = t1['trip_month'].dt.strftime('%Y-%m-%d')
  t1 = t1.drop(columns=['sign_up'])

  # ---- Payment method: trips per bucket, then each bucket's share of trips ----
  payment_regions = [
    ('SG', ['Cash', 'Card', 'Others']),
    ('KH', ['Cash', 'Card', 'Others']),
    ('VN', ['Cash', 'Card', 'Others']),
    ('TH', ['Cash', 'Card', 'Others']),
    ('HK', ['Cash', 'Card', 'Others']),
    ('NY', ['Card', 'Mobile', 'Others']),
  ]
  bucket_names = {'CASH': 'Cash', 'CARD': 'Card', 'CREDITCARD': 'Card', 'MOBILE_PAY': 'Mobile', 'OTHER': 'Others'}

  payments = pd.concat([df8, df9], ignore_index=True)
  payments['bucket'] = payments['payment_bucket'].map(bucket_names)
  payment_trips = payments.groupby(['region_name', 'bucket'])['finished_trips'].sum()

  payment_row = [start_date]
  for region, buckets in payment_regions:
    trips = [int(payment_trips.get((region, b), 0)) for b in buckets]
    total = sum(trips)
    payment_row += trips + [t / total if total else None for t in trips]

  # Save to Excel
  output_file = f'Monthly_Report_S_{output_date}.xlsx'

  with pd.ExcelWriter(output_file, engine='xlsxwriter') as writer:
    summary.to_excel(writer, sheet_name='Summary', index=False)
    breakdown.to_excel(writer, sheet_name='Breakdown', index=False)
    t1.to_excel(writer, sheet_name='KH T1', index=False)

    # Payment Method: three header rows (region / Trips-% / bucket), like the reporting sheet
    book = writer.book
    ws = book.add_worksheet('Payment Method')
    head = book.add_format({'bold': True, 'align': 'center'})
    num = book.add_format({'num_format': '#,##0'})
    pct = book.add_format({'num_format': '0%'})

    ws.write(2, 0, 'trip_month', head)
    ws.write(3, 0, payment_row[0])
    col = 1
    for region, buckets in payment_regions:
      ws.merge_range(0, col, 0, col + 5, region, head)
      ws.merge_range(1, col, 1, col + 2, 'Trips', head)
      ws.merge_range(1, col + 3, 1, col + 5, '%', head)
      for i, b in enumerate(buckets + buckets):
        ws.write(2, col + i, b, head)
        value = payment_row[col + i]
        if value is not None:
          ws.write(3, col + i, value, num if i < 3 else pct)
      col += 6
    ws.set_column(0, 0, 12)

  slack = SlackBot()
  slack.uploadFile(output_file, 
                   os.getenv('SLACK_CHANNEL'),
                   f'Monthly Report S for {output_date}')

  # The same month laid out like the Monthly Operational Matrix sheet, to copy in tab by tab.
  rows_file = write_sheet_rows(f'Monthly_Report_S_{output_date}_sheet_rows.csv', summary_cols, breakdown, t1,
                               payment_regions, payment_row, start_date)
  slack.uploadFile(rows_file,
                   os.getenv('SLACK_CHANNEL'),
                   f'Monthly Report S for {output_date} (rows to copy into the sheet)')

if __name__ == '__main__':
  main()
