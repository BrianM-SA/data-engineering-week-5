from __future__ import absolute_import
import argparse
import logging
import os
import apache_beam as beam
from apache_beam.io import ReadFromText
from apache_beam.io import WriteToText
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.options.pipeline_options import SetupOptions

class Transform(beam.DoFn):
  # Use classes and functions to perform transformations on your PCollections
  # Yeld the element(s) needed as input for the next transform
  def process(self, element):
      yield element
class FormatUserRow(beam.DoFn):
   
   def process(self,element):
      if element.strip().startswith("User,"):
         return
      parts=element.strip().split(",")
      if len(parts)<5:
         return
      
      user=parts[0].strip()
      gender=parts[1].strip().lower()
      age=parts[2].strip()
      address=parts[3].strip()       
      date_joined=parts[4].strip()

      address_parts=address.rsplit('-', 2)
      formatted_address=','.join(address_parts)
      formatted_date=date_joined.replace('/', '-')

      yield '{};{};{};{};{}'.format(user, gender, age, formatted_address, formatted_date)  

   
class ExtractGender(beam.DoFn):
  def process(self, element):
      if element.strip().startswith('User,'):
          return
      parts=element.strip().split(',')
      yield parts[1].strip()

class ComputeGenderPercentage(beam.DoFn):
  def process(self, counts):
      total=sum(c for g, c in counts)
      result={}
      for gender, count in counts:
          result[gender]=round(count / total, 2)
      yield ('gender', result)

class ExtractDate(beam.DoFn):
  def process(self, element):
      if element.strip().startswith('User,'):
          return
      parts=element.strip().split(',')
      date=parts[4].strip().replace('/', '-')
      yield (date, 1)
class ExtractState(beam.DoFn):
  def process(self, element):
      if element.strip().startswith('User,'):
          return
      parts=element.strip().split(',')
      address=parts[3].strip()
      addr_parts=address.rsplit('-', 2)
      if len(addr_parts)>=3:
          state=addr_parts[1]
      else:
          state='Unknown'
      yield (state, 1)

def run(argv=None, save_main_session=True):
  parser = argparse.ArgumentParser()
  parser.add_argument(
      '--input',
      dest='input',
      required=True,
      help='Input file to process.')
  parser.add_argument(
      '--output',
      dest='output',
      required=True,
      help='Output directory for result files.')
  known_args, pipeline_args = parser.parse_known_args(argv)

  pipeline_options = PipelineOptions(pipeline_args)
  pipeline_options.view_as(SetupOptions).save_main_session = save_main_session

  os.makedirs(known_args.output, exist_ok=True)


  p1=beam.Pipeline(options=pipeline_options)
  (p1
    | 'Read Users' >> ReadFromText(known_args.input)
    | 'Format Rows' >> beam.ParDo(FormatUserRow())
    | 'Write Marketing' >> WriteToText(
        os.path.join(known_args.output, 'marketing_format'),
        file_name_suffix='.txt',
        header='User;Gender;Age;Address;Date joined')
  )
  result1=p1.run()
  result1.wait_until_finish()

  p2a = beam.Pipeline(options=pipeline_options)
  (p2a
    | 'Read Users' >> ReadFromText(known_args.input)
    | 'Extract Gender' >> beam.ParDo(ExtractGender())
    | 'Count Genders' >> beam.combiners.Count.PerElement()
    | 'Collect Counts' >> beam.combiners.ToList()
    | 'Compute Percentage' >> beam.ParDo(ComputeGenderPercentage())
    | 'Format' >> beam.Map(str)
    | 'Write Gender' >> WriteToText(
        os.path.join(known_args.output, 'gender_totals'),
        file_name_suffix='.txt')
  )
  result2a=p2a.run()
  result2a.wait_until_finish()

  p2b=beam.Pipeline(options=pipeline_options)
  (p2b
    | 'Read Users' >> ReadFromText(known_args.input)
    | 'Extract Date' >> beam.ParDo(ExtractDate())
    | 'Sum Per Date' >> beam.CombinePerKey(sum)
    | 'Format' >> beam.Map(str)
    | 'Write Dates' >> WriteToText(
        os.path.join(known_args.output, 'customer_totals'),
        file_name_suffix='.txt')
  )
  result2b=p2b.run()
  result2b.wait_until_finish()

  p2c=beam.Pipeline(options=pipeline_options)
  (p2c
    | 'Read Users' >> ReadFromText(known_args.input)
    | 'Extract State' >> beam.ParDo(ExtractState())
    | 'Sum Per State' >> beam.CombinePerKey(sum)
    | 'Format' >> beam.Map(str)
    | 'Write States' >> WriteToText(
        os.path.join(known_args.output, 'state_totals'),
        file_name_suffix='.txt')
  )
  result2c=p2c.run()
  result2c.wait_until_finish()

  logging.info('All tasks complete!')


if __name__ == '__main__':
  logging.getLogger().setLevel(logging.INFO)
  run()