import os
from pathlib import Path
from typing import Optional

import conffwk

from drunc.exceptions import DruncSetupException
from drunc.fsm._protocols import ContextProtocol, InitConfigurationProtocol
from drunc.fsm.core import FSMAction
from drunc.utils.utils import file_is_read_only, get_logger


class ReloadConf(FSMAction):
    def __init__(self, configuration: InitConfigurationProtocol) -> None:
        super().__init__(name="reload-conf")
        self.log = get_logger("controller.iface.reload-conf")
        self.conf_dict = {p.name: p.value for p in configuration.parameters}

    def get_full_db_path(self, file: str) -> str:
        """
         Find the path of the DB
     
         Parse through the DUNEDAQ_DB_PATH, look for the passed file. If it exists, return
         the full path. Otherwise, returns the full path with respect to current working directory.
     
         Raise an error if multiple values match the parameter.
     
         Args:
             file - path to the configuration.
        """
        # If the path is absolute, return it straight away
        if os.path.isabs(file):
            return file

        # Get the env var that points to the configuration files. If it doesn't exist, raise
        # an exception
        search_path_str: str = os.environ.get("DUNEDAQ_DB_PATH", "")
        if search_path_str == "":
            self.log.warning("DUNEDAQ_DB_PATH not set")
            return os.path.abspath(file)

        # Split the contents of DUNEDAQ_DB_PATH, this is expected to contain multiple values
        search_paths: list[str] = search_path_str.split(":")

        # Validate there are entries here
        if not search_paths:
            self.log.warning("DUNEDAQ_DB_PATH is empty")
            return os.path.abspath(file)

        # Find the matched paths
        matched_configuration_files: list[str] = []

        # Iterate through the search paths to find the configuration file.
        for path in search_paths:
            # Strip out None or empty entries (e.g. due to trailing colons)
            if not path:
                continue

            # Check the DB path
            candidate_path = os.path.join(path, file)
            if os.path.exists(candidate_path):
                matched_configuration_files.append(os.path.abspath(candidate_path))
                continue

            ## Check the parent of the DB path
            #parent_candidate = os.path.join(os.path.dirname(path), file)
            #if os.path.exists(parent_candidate):
            #    abs_parent_candidate = os.path.abspath(parent_candidate)
            #    if abs_parent_candidate not in matched_configuration_files:
            #        matched_configuration_files.append(abs_parent_candidate)

        # Clean up duplicates (in case of symlinks or trailing slashes)
        unique_matched_files: list[str] = list(set(matched_configuration_files))

        # If no matches are found in DUNEDAQ_DB_PATH or its parents
        if not unique_matched_files:
            err_str = f"No files found in DUNEDAQ_DB_PATH matching {file}."
            raise DruncSetupException(err_str)

        # Prefer the first writable match
        returned_path = unique_matched_files[0]
        return returned_path
        


    def reload_conf(self, 
                    new_file: str, 
                    session: str,
                    check_existence:bool,
                    _input_data: dict[str, object]
    ) -> dict[str, object]:

        file_path = new_file
        # check if the file exists
        if check_existence :
            file_path = self.get_full_db_path(new_file)
            if not file_path.exists():
                raise DruncSetupException(f"Configuration file {new_file} not found")

        # tries to open the file to see if the configuration is valid
        db = conffwk.Configuration('oksconflibs:' + file_path)
        db.get_dal(class_name="Session", uid=session)

        # Add the information in the data sent to Applications
        block = dict()
        block["confspec"] = file_path
        block["session"] = session        
        _input_data["reload_configuration"]=block
        
        return _input_data

    def optional_reconf(
            self,
            _input_data: dict[str, object],
            _context: ContextProtocol, 
            new_file: Optional[str] = None,
            **kwargs: object,
    ) -> dict[str, object]:
       
        if not new_file:
           return _input_data

        return self.reload_conf(
            new_file, 
            session=_context.configuration.oks_key.session,
            check_existence = True,
            _input_data=_input_data
        )

    def forceful_reconf(
            self,
            _input_data: dict[str, object],
            _context: ContextProtocol, 
            new_file: Optional[str] = None,
            **kwargs: object,
    ) -> dict[str, object]:

        check_existence = True
        
        if not new_file:
            # in this case the file is the same
            new_file = _context.configuration.initial_data.split(":")[1]
            check_existence = False

        return self.reload_conf(
            new_file, 
            session=_context.configuration.oks_key.session,
            check_existence = check_existence,
            _input_data=_input_data
        )
