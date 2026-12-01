#include "tachyon/version.hpp"

#ifndef TACHYON_VERSION_STRING
#error "TACHYON_VERSION_STRING must be defined by the build system"
#endif

namespace tachyon {

std::string_view version() noexcept {
    return TACHYON_VERSION_STRING;
}

}  // namespace tachyon
