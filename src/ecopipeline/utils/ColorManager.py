# plotly's DEFAULT_PLOTLY_COLORS, copied so plotly is not a dependency
DEFAULT_PLOTLY_COLORS = ['rgb(31, 119, 180)', 'rgb(255, 127, 14)', 'rgb(44, 160, 44)', 'rgb(214, 39, 40)',
                         'rgb(148, 103, 189)', 'rgb(140, 86, 75)', 'rgb(227, 119, 194)', 'rgb(127, 127, 127)',
                         'rgb(188, 189, 34)', 'rgb(23, 190, 207)']
import re
import pandas as pd

class ColorManager():
    def __init__(self, csv_file_path : str = None, substring_list : list = [], regex_list = [], color_list : list = DEFAULT_PLOTLY_COLORS):
        self.color_index = 0
        self.color_list = color_list
        self.sub_color_managers = []
        self.substring_list = substring_list
        self.regex_list = regex_list

        if not csv_file_path is None:
            df = pd.read_csv(csv_file_path)
            # Identify column groups based on headers
            matching_substring_cols = [col for col in df.columns if "matching substring" in col]
            matching_regex_cols = [col for col in df.columns if "matching regex" in col]
            color_cols = [col for col in df.columns if "color" in col]
            # Iterate through each row and create lists
            for index, row in df.iterrows():
                matching_substrings = [str(row[col]) for col in matching_substring_cols if pd.notna(row[col])]
                matching_regex = [str(row[col]) for col in matching_regex_cols if pd.notna(row[col])]
                colors = [str(row[col]) for col in color_cols if pd.notna(row[col])]
                self.sub_color_managers.append(ColorManager(
                    substring_list=matching_substrings,
                    regex_list=matching_regex,
                    color_list=colors
                ))

    def assign_color(self, var_name : str) -> str:
        if len(self.sub_color_managers) > 0:
            for sub_color_manager in self.sub_color_managers:
                if sub_color_manager.contains_var(var_name):
                    return sub_color_manager.assign_color(var_name)
        color = self.color_list[self.color_index % len(self.color_list)]
        self.color_index = self.color_index + 1
        return color
    
    def contains_var(self, var_name) -> bool:
        if len(self.substring_list)>0:

            for sub_string in self.substring_list:
                if sub_string in var_name:
                    return True
        if len(self.regex_list)>0:
            for reg in self.regex_list:
                if re.match(rf"{reg}", var_name):
                    return True
        return False

    def reset_manager(self):
        if len(self.sub_color_managers) > 0:
            for sub_color_manager in self.sub_color_managers:
                sub_color_manager.reset_manager()
        self.color_index = 0
    