import sys
import pytest
from mode.utils.mocks import patch
from faust.utils.platforms import max_open_files


class test_max_open_files:

    def test_no_resource_module(self):
        with patch.dict(sys.modules, resource=None):
            assert max_open_files() is None

    def test_returns_hard_limit(self):
        with patch('resource.getrlimit', return_value=(1024, 8192)):
            assert max_open_files() == 8192

    def test_unlimited_on_linux(self):
        import resource
        with patch('resource.getrlimit',
                   return_value=(1024, resource.RLIM_INFINITY)):
            with patch('platform.system', return_value='Linux'):
                assert max_open_files() is None

    def test_unlimited_on_macos(self):
        import resource
        with patch('resource.getrlimit',
                   return_value=(1024, resource.RLIM_INFINITY)):
            with patch('platform.system', return_value='Darwin'):
                with patch('subprocess.check_output') as check_output:
                    check_output.return_value = (
                        b'kern.maxfilesperproc: 24576\n')
                    assert max_open_files() == 24576
                check_output.assert_called_once_with([
                    'sysctl', '-q', 'kern.maxfilesperproc',
                ])

    def test_does_not_change_process_limits(self):
        import resource
        before = resource.getrlimit(resource.RLIMIT_NOFILE)
        max_open_files()
        assert resource.getrlimit(resource.RLIMIT_NOFILE) == before

    def test_real_limit_is_int_or_none(self):
        limit = max_open_files()
        assert limit is None or isinstance(limit, int)


@pytest.mark.parametrize('output,expected', [
    (b'kern.maxfilesperproc: 24576\n', 24576),
    (b'kern.maxfilesperproc:12288', 12288),
])
def test_max_open_files__macos_output_parsing(output, expected):
    import resource
    with patch('resource.getrlimit',
               return_value=(1024, resource.RLIM_INFINITY)):
        with patch('platform.system', return_value='Darwin'):
            with patch('subprocess.check_output', return_value=output):
                assert max_open_files() == expected
